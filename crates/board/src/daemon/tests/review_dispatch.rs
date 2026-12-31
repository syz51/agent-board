use super::*;

#[test]
fn classify_review_effort_covers_size_diff_security_and_after_merge_branches() {
    use crate::config::ReviewEffort;
    use board_proto::{Priority, TaskSize};

    let make_task = |title: &str, body: &str, size: Option<TaskSize>| -> Task {
        let now: Timestamp = "2026-11-27T10:00:00Z".parse().unwrap();
        Task {
            id: "factory-1".parse().unwrap(),
            board: "factory".parse().unwrap(),
            title: title.to_owned(),
            body: body.to_owned(),
            acceptance: String::new(),
            status: TaskStatus::Review,
            priority: Priority::P2,
            owner: None,
            owner_handle: None,
            owner_stale: false,
            created_by: "claude:worker".parse().unwrap(),
            parent: None,
            child_count: 0,
            blockers: Vec::new(),
            blocked_reason: None,
            auto: true,
            not_before: None,
            ready: false,
            blockers_closed: false,
            proposal: false,
            is_proposal: None,
            feedback: None,
            rank: None,
            summary: None,
            version: 1,
            created_at: now,
            updated_at: now,
            snippet: None,
            any_word: false,
            dropped_words: Vec::new(),
            partial_matches: 0,
            partial_match_boards: Vec::new(),
            repo: Some("github.com/o/r".to_owned()),
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
            preferred_runner: None,
            origin: None,
            size,
            cooled_at: None,
            ready_at: None,
            report_count: 0,
            effective_priority: None,
            expedited: false,
            wait_for_device: None,
            claim_held: None,
        }
    };
    let files = |list: &[&str]| -> Vec<String> { list.iter().map(|s| (*s).to_owned()).collect() };

    // 1. Substantive code PRs (s, m, l, unknown, None) stay Tier 3 High.
    for size in [
        Some(TaskSize::S),
        Some(TaskSize::M),
        Some(TaskSize::L),
        Some(TaskSize::Unknown),
        None,
    ] {
        let task = make_task("Refactor dispatch scoring", "", size);
        assert_eq!(
            classify_review_effort(
                &task,
                false,
                &files(&["crates/board/src/daemon.rs"]),
                false,
                false
            ),
            ReviewEffort::High,
            "size={size:?} code PR must stay High"
        );
    }

    // 2. Non-security `xs` PR without prior fail/finding falls to Tier 1 Low;
    //    with a prior fail/finding note it escalates to Tier 2 Medium.
    let xs_task = make_task("Fix typo in render output", "", Some(TaskSize::Xs));
    assert_eq!(
        classify_review_effort(
            &xs_task,
            false,
            &files(&["crates/board/src/render.rs"]),
            false,
            false
        ),
        ReviewEffort::Low
    );
    assert_eq!(
        classify_review_effort(
            &xs_task,
            false,
            &files(&["crates/board/src/render.rs"]),
            false,
            true
        ),
        ReviewEffort::Medium
    );
    assert_eq!(
        classify_review_effort(&xs_task, false, &[], false, false),
        ReviewEffort::Low
    );
    // Truncated file list stays conservatively High even for `xs`.
    assert_eq!(
        classify_review_effort(
            &xs_task,
            false,
            &files(&["crates/board/src/render.rs"]),
            true,
            false
        ),
        ReviewEffort::High
    );
    // LLM-token wording in an xs title is NOT misclassified as auth-token security work.
    let xs_llm_tokens = make_task(
        "Reduce cached token usage in review prepack",
        "",
        Some(TaskSize::Xs),
    );
    assert_eq!(
        classify_review_effort(
            &xs_llm_tokens,
            false,
            &files(&["crates/board/src/daemon/prepack.rs"]),
            false,
            false
        ),
        ReviewEffort::Low
    );

    // 3. Security/hook/scheduler/migration/deploy PRs ALWAYS stay Tier 3 High even when `xs`.
    for sec_path in [
        "crates/board-server/src/auth.rs",
        "crates/board/src/mcp_http/oauth.rs",
        ".github/workflows/ci.yml",
        "deploy/upgrade.sh",
        ".env.production",
        "hooks/guard-pr-merge.sh",
        "crates/board/src/hook.rs",
        "crates/board/src/hook/launch.rs",
        "crates/board-server/src/ops/dispatch.rs",
        "crates/board-server/migrations/001_init.sql",
        "crates/board/src/scheduler.rs",
        "Dockerfile",
    ] {
        assert_eq!(
            classify_review_effort(&xs_task, false, &files(&[sec_path]), false, false),
            ReviewEffort::High,
            "security/hook/scheduler/migration/deploy path {sec_path} must override xs"
        );
    }
    for (title, body) in [
        ("Fix bearer token validation on /v1/admin", ""),
        ("Harden sandbox permission check", ""),
        (
            "Fix path handling",
            "Prevents path traversal when resolving worktree",
        ),
        ("Patch parser", "Mitigates CVE-2026-12345"),
    ] {
        let sec_task = make_task(title, body, Some(TaskSize::Xs));
        assert_eq!(
            classify_review_effort(&sec_task, false, &files(&["src/api.rs"]), false, false),
            ReviewEffort::High,
            "security task {title:?} must override xs"
        );
    }

    // 4. Docs / prompt-only diffs drop to Tier 1 Low on first pass and Tier 2 Medium on retry.
    let m_docs_task = make_task("Document auth token rotation", "", Some(TaskSize::M));
    assert_eq!(
        classify_review_effort(
            &m_docs_task,
            false,
            &files(&[
                "docs/DEPLOY.md",
                "prompts/judges/review.md",
                "README.md",
                "docs/notes.txt",
                "LICENSE",
            ]),
            false,
            false
        ),
        ReviewEffort::Low
    );
    assert_eq!(
        classify_review_effort(
            &m_docs_task,
            false,
            &files(&["docs/DEPLOY.md", "prompts/judges/review.md"]),
            false,
            true
        ),
        ReviewEffort::Medium
    );
    // Mixed docs + code is NOT docs-only -> stays High for s/m/l/None.
    assert_eq!(
        classify_review_effort(
            &m_docs_task,
            false,
            &files(&["docs/DESIGN.md", "crates/board/src/daemon.rs"]),
            false,
            false
        ),
        ReviewEffort::High
    );
    // Build/dependency `.txt` files are NOT docs-only.
    let s_task = make_task("Bump dependencies", "", Some(TaskSize::S));
    assert_eq!(
        classify_review_effort(&s_task, false, &files(&["requirements.txt"]), false, false),
        ReviewEffort::High
    );
    assert_eq!(
        classify_review_effort(&s_task, false, &files(&["CMakeLists.txt"]), false, false),
        ReviewEffort::High
    );
    // Truncated file lists must NOT be assumed docs-only.
    assert_eq!(
        classify_review_effort(
            &m_docs_task,
            false,
            &files(&["docs/DESIGN.md"]),
            true,
            false
        ),
        ReviewEffort::High
    );
    // Empty file list with unestimated size stays High conservatively.
    let unestimated = make_task("Review something", "", None);
    assert_eq!(
        classify_review_effort(&unestimated, false, &[], false, false),
        ReviewEffort::High
    );

    // 5. After-merge verification reviews drop to Tier 2 Medium regardless of task size/title.
    let large_sec = make_task("Harden OAuth token flow", "", Some(TaskSize::L));
    assert_eq!(
        classify_review_effort(&large_sec, true, &files(&["src/oauth.rs"]), false, false),
        ReviewEffort::Medium
    );
}

#[tokio::test]
async fn pull_dispatch_review_applies_adaptive_thought_level_end_to_end() {
    use board_proto::{
        AddNote, CreateBoard, CreateRun, CreateTask, NoteKind, Priority, RegisterAgent, RunOrigin,
        TaskSize, UpdateTask,
    };
    use board_server::{AppState, Db, ManualClock, ServerConfig};
    use tokio::net::TcpListener;

    let pr_map: Arc<std::sync::Mutex<BTreeMap<String, crate::gh::PullRequest>>> =
        Arc::new(std::sync::Mutex::new(BTreeMap::new()));

    struct MapGh(Arc<std::sync::Mutex<BTreeMap<String, crate::gh::PullRequest>>>);

    impl Gh for MapGh {
        fn view<'a>(
            &'a self,
            _project: &'a Path,
            url: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::PullRequest>> {
            let found = self.0.lock().unwrap().get(url).cloned();
            let url = url.to_owned();
            Box::pin(async move { found.ok_or_else(|| anyhow::anyhow!("unknown test PR {url}")) })
        }

        fn ready<'a>(&'a self, _project: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<()>> {
            if let Some(entry) = self.0.lock().unwrap().get_mut(pr) {
                entry.draft = false;
                if entry.merge_state == crate::gh::MergeState::Waits {
                    entry.merge_state = crate::gh::MergeState::Clean;
                }
            }
            Box::pin(async { Ok(()) })
        }

        fn update_branch<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
            Box::pin(async { Ok(crate::gh::Updated::Done) })
        }

        fn merge<'a>(
            &'a self,
            _project: &'a Path,
            pr: &'a str,
            _head: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
            if let Some(entry) = self.0.lock().unwrap().get_mut(pr) {
                entry.state = PrState::Merged;
                entry.merge_commit = Some("9999999999999999999999999999999999999999".to_owned());
            }
            Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
        }

        fn commit_check_status<'a>(
            &'a self,
            _project: &'a Path,
            _pr_url: Option<&'a str>,
            _sha: &'a str,
            _check_name: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::Checks>> {
            Box::pin(async { Ok(crate::gh::Checks::Passed) })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server.db");
    let db = Db::open(&db_path).unwrap();
    let t0: Timestamp = "2026-11-27T10:00:00Z".parse().unwrap();
    let clock = Arc::new(ManualClock::new(t0));
    let state = AppState::new(db, &ServerConfig::new(db_path), clock);
    let dev: DeviceName = "mac-review".parse().unwrap();
    let token = state.create_device(&dev, true).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let srv_state = state.clone();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(srv_state)).await;
    });

    let client_as =
        |agent: Option<AgentId>| Client::new(&base_url, token.clone(), agent, None).unwrap();
    let worker_id: AgentId = "claude:worker-rev".parse().unwrap();
    let review_id: AgentId = "antigravity:run-prev-review".parse().unwrap();
    let dispatch_id: AgentId = format!("dispatch:{dev}").parse().unwrap();
    let admin_client = client_as(Some(dispatch_id.clone()));
    let worker_client = client_as(Some(worker_id.clone()));
    let review_client = client_as(Some(review_id.clone()));

    for (c, id, role) in [
        (&worker_client, &worker_id, AgentRole::Worker),
        (&review_client, &review_id, AgentRole::Worker),
        (&admin_client, &dispatch_id, AgentRole::Coordinator),
    ] {
        c.register(&RegisterAgent {
            id: id.clone(),
            device: dev.clone(),
            runtime: Runtime::Antigravity,
            role,
            repo: Some("github.com/o/r".into()),
            branch: None,
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    }

    admin_client
        .create_board(&CreateBoard {
            slug: "factory".parse().unwrap(),
            title: "Factory".into(),
            goal: String::new(),
            repos: vec!["github.com/o/r".into()],
            autopilot: true,
            home_devices: vec![dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    // Set up a real local git repository + bare origin with distinct PR branches.
    let origin = dir.path().join("origin.git");
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&origin).unwrap();
    std::fs::create_dir_all(&repo_dir).unwrap();
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    run_git(&origin, &["init", "--bare", "-b", "main"]);
    run_git(&repo_dir, &["init", "-b", "main"]);
    run_git(
        &repo_dir,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::create_dir_all(repo_dir.join("src")).unwrap();
    std::fs::create_dir_all(repo_dir.join("docs")).unwrap();
    std::fs::create_dir_all(repo_dir.join("prompts/judges")).unwrap();
    std::fs::write(repo_dir.join("src/lib.rs"), "pub fn a() {}\n").unwrap();
    std::fs::write(
        repo_dir.join("src/auth.rs"),
        "pub fn check() -> bool { true }\n",
    )
    .unwrap();
    std::fs::write(repo_dir.join("docs/DESIGN.md"), "# Design\n").unwrap();
    std::fs::write(repo_dir.join("prompts/judges/review.md"), "# Review\n").unwrap();
    run_git(&repo_dir, &["add", "."]);
    run_git(&repo_dir, &["commit", "-m", "init"]);
    let main_sha = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    run_git(&repo_dir, &["push", "-u", "origin", "main"]);

    let make_branch = |branch: &str, file: &str, contents: &str| -> String {
        run_git(&repo_dir, &["checkout", "-b", branch, "main"]);
        std::fs::write(repo_dir.join(file), contents).unwrap();
        run_git(&repo_dir, &["add", file]);
        run_git(&repo_dir, &["commit", "-m", branch]);
        let sha = run_git(&repo_dir, &["rev-parse", "HEAD"]);
        run_git(&repo_dir, &["push", "-u", "origin", branch]);
        run_git(&repo_dir, &["checkout", "main"]);
        sha
    };

    let create_review_task = |title: &str, size: Option<TaskSize>| {
        let worker_client = worker_client.clone();
        let worker_id = worker_id.clone();
        let title = title.to_owned();
        async move {
            let created = worker_client
                .create_task(&CreateTask {
                    agent: worker_id.clone(),
                    board: "factory".parse().unwrap(),
                    title,
                    body: String::new(),
                    acceptance: String::new(),
                    priority: Priority::P2,
                    parent: None,
                    blockers: vec![],
                    auto: Some(true),
                    claim: true,
                    not_before: None,
                    rank: None,
                    rank_top: false,
                    repo: Some("github.com/o/r".into()),
                    weight: None,
                    resource_units: None,
                    requires: vec![],
                    tolerations: vec![],
                    conflict_keys: vec![],
                    affinity: None,
                    preferred_runner: None,
                    origin: None,
                    size,
                    before: None,
                    after: None,
                    expedited: None,
                    wait_for_device: None,
                    proposal: None,
                })
                .await
                .unwrap();
            worker_client
                .update_task(
                    &created.id,
                    &UpdateTask {
                        agent: Some(worker_id.clone().into()),
                        version: created.version,
                        status: Some(TaskStatus::Review),
                        title: None,
                        body: None,
                        acceptance: None,
                        priority: None,
                        blockers: None,
                        blocked_reason: None,
                        auto: None,
                        not_before: None,
                        rank: None,
                        owner: None,
                        reason: None,
                        repo: None,
                        weight: None,
                        resource_units: None,
                        requires: None,
                        tolerations: None,
                        conflict_keys: None,
                        affinity: None,
                        preferred_runner: None,
                        size: None,
                        cooled: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                        parent: None,
                    },
                )
                .await
                .unwrap();
            created.id
        }
    };

    // Mark worker idle so pre-merge reviews are immediately eligible.
    worker_client
        .set_state(
            &worker_id,
            &board_proto::AgentStateUpdate {
                state: AgentState::Idle,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    let fake_runner = crate::runner::FakeRunner::new("acp");
    let mut daemon_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        judge_models: crate::config::JudgeModels {
            review: Some(crate::config::ThreadModel {
                provider: "antigravity".into(),
                model: "gemini-4-neon".into(),
                options: [("thought_level".into(), "high".into())].into(),
            }),
            ..Default::default()
        },
        ..Config::default()
    };
    daemon_cfg
        .projects
        .insert("github.com/o/r".into(), repo_dir.clone());
    let ctx = Ctx {
        home: Home::at(dir.path().join("home")),
        config: daemon_cfg,
        client: client_as(None),
        device: dev.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None))
        .with_runner(fake_runner.clone())
        .with_gh(MapGh(Arc::clone(&pr_map)));
    daemon.send_heartbeat(t0).await.unwrap();

    let user_client = client_as(None);

    // Helper: drive one review task, read its spawned thought_level, then close task & run.
    async fn run_case(
        daemon: &mut Daemon,
        fake_runner: &crate::runner::FakeRunner,
        user_client: &Client,
        task_id: TaskId,
        t: Timestamp,
    ) -> Option<String> {
        let before = fake_runner.spawns().len();
        daemon.reconcile(t).await.unwrap();
        let spawns = fake_runner.spawns();
        assert_eq!(
            spawns.len(),
            before + 1,
            "expected 1 spawned review for {task_id}"
        );
        let spec = &spawns[before].spec;
        let thought = spec
            .model
            .as_ref()
            .and_then(|m| m.options.get("thought_level"))
            .cloned();
        // Cancel the server run and drop the task so the next case runs cleanly.
        let run_id: RunId = spec.run_id.parse().unwrap();
        user_client
            .update_run(
                &run_id,
                &UpdateRun {
                    state: Some(RunState::Cancelled),
                    ..UpdateRun::default()
                },
            )
            .await
            .unwrap();
        let _ =
            daemon
                .db()
                .update_local_run_state(run_id.as_str(), LocalRunState::Cancelled, None, t);
        let _ = daemon.db().remove_resource(&format!("run:{run_id}"));
        let detail = user_client.task(&task_id).await.unwrap();
        user_client
            .update_task(
                &task_id,
                &UpdateTask {
                    agent: None,
                    version: detail.task.version,
                    status: Some(TaskStatus::Dropped),
                    reason: Some("done testing case".into()),
                    title: None,
                    body: None,
                    acceptance: None,
                    priority: None,
                    blockers: None,
                    blocked_reason: None,
                    auto: None,
                    not_before: None,
                    rank: None,
                    owner: None,
                    repo: None,
                    weight: None,
                    resource_units: None,
                    requires: None,
                    tolerations: None,
                    conflict_keys: None,
                    affinity: None,
                    preferred_runner: None,
                    size: None,
                    cooled: None,
                    before: None,
                    after: None,
                    expedited: None,
                    wait_for_device: None,
                    proposal: None,
                    parent: None,
                },
            )
            .await
            .unwrap();
        thought
    }

    let register_pr_for_task = |task_id: &TaskId, pr_num: u32, head_ref: &str, head_oid: String| {
        let url = format!("https://github.com/o/r/pull/{pr_num}");
        pr_map.lock().unwrap().insert(
            url.clone(),
            crate::gh::PullRequest {
                url: url.clone(),
                state: PrState::Open,
                draft: true,
                base_ref: "main".to_owned(),
                head_ref: head_ref.to_owned(),
                head_oid,
                cross_repository: false,
                merge_commit: None,
                merge_state: crate::gh::MergeState::Clean,
                draft_mergeable: false,
                review_decision: crate::gh::ReviewDecision::None,
                checks: crate::gh::Checks::Passed,
                passed_checks: vec!["rust".to_owned()],
                billing_refused_checks: Vec::new(),
            },
        );
        let _ = task_id;
        url
    };

    let park_worker_idle = || {
        let worker_client = worker_client.clone();
        let worker_id = worker_id.clone();
        async move {
            worker_client
                .set_state(
                    &worker_id,
                    &board_proto::AgentStateUpdate {
                        state: AgentState::Idle,
                        paused_until: None,
                        said: None,
                        token_usage: None,
                        stop: None,
                    },
                )
                .await
                .unwrap();
        }
    };

    // Case A: Size::M code PR -> thought_level = "high".
    let t_m = create_review_task("Implement scheduler rule", Some(TaskSize::M)).await;
    let b_m = format!("task/{t_m}");
    let sha_m = make_branch(&b_m, "src/lib.rs", "pub fn a() { 1; }\n");
    let pr_m = register_pr_for_task(&t_m, 101, &b_m, sha_m);
    let _ = worker_client
        .add_note(
            &t_m,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_m}"),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    assert_eq!(
        run_case(&mut daemon, &fake_runner, &user_client, t_m, t0)
            .await
            .as_deref(),
        Some("high"),
        "m code PR must stay high"
    );

    // Case B: Size::Xs security-sensitive PR (src/auth.rs) -> thought_level = "high".
    let t_sec = create_review_task("Tweak check helper", Some(TaskSize::Xs)).await;
    let b_sec = format!("task/{t_sec}");
    let sha_sec = make_branch(&b_sec, "src/auth.rs", "pub fn check() -> bool { false }\n");
    let pr_sec = register_pr_for_task(&t_sec, 102, &b_sec, sha_sec);
    let _ = worker_client
        .add_note(
            &t_sec,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_sec}"),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    assert_eq!(
        run_case(
            &mut daemon,
            &fake_runner,
            &user_client,
            t_sec,
            t0 + TimeDelta::minutes(1)
        )
        .await
        .as_deref(),
        Some("high"),
        "xs security-sensitive diff must stay high"
    );

    // Case C: Size::Xs non-security trivial code PR (<= 40 LOC, <= 2 files, green CI,
    // clean PR) -> Tier 0 $0 deterministic auto-pass (0 LLM spawns, Trail Rule pass note
    // accepted as standing_review_pass by board-server, then advances straight to Merge
    // and closes `done` at $0!).
    let t_xs = create_review_task("Fix tiny formatting bug", Some(TaskSize::Xs)).await;
    let b_xs = format!("task/{t_xs}");
    let sha_xs = make_branch(&b_xs, "src/lib.rs", "pub fn a() { 2; }\n");
    let pr_xs = register_pr_for_task(&t_xs, 103, &b_xs, sha_xs.clone());
    pr_map.lock().unwrap().get_mut(&pr_xs).unwrap().draft = false;
    let _ = worker_client
        .add_note(
            &t_xs,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_xs}"),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    let spawns_before_t0 = fake_runner.spawns().len();
    // In a single reconcile tick, Tier 0 auto-passes `t_xs` at $0, board-server accepts
    // the pass as `standing_review_pass` and immediately issues `RunKind::Merge`, and
    // `DeterministicRunner` merges `pr_xs` and closes `t_xs` to `TaskStatus::Done`.
    daemon.reconcile(t0 + TimeDelta::minutes(2)).await.unwrap();
    assert_eq!(
        fake_runner.spawns().len(),
        spawns_before_t0,
        "Tier 0 -> Merge must finish at $0 LLM spawns"
    );
    let merged_xs = user_client.task(&t_xs).await.unwrap();
    assert_eq!(
        merged_xs.task.status,
        TaskStatus::Done,
        "Tier 0 auto-passed PR must advance straight through Merge to Done"
    );
    let pass_xs = merged_xs
        .notes
        .iter()
        .find(|n| n.kind == NoteKind::Decision && n.text.contains(judges::TIER0_PASS_MARKER))
        .expect("Trail Rule Tier 0 review: pass note must be recorded on task");
    assert!(pass_xs.text.contains(&sha_xs), "{}", pass_xs.text);
    assert!(pass_xs.text.contains("rust"), "{}", pass_xs.text);
    assert!(pass_xs.text.contains("src/lib.rs"), "{}", pass_xs.text);

    // Case C2: Size::M small docs-only PR (docs/DESIGN.md) -> Tier 0 $0 auto-pass.
    let t_doc_t0 = create_review_task("Fix typo in design doc", Some(TaskSize::M)).await;
    let b_doc_t0 = format!("task/{t_doc_t0}");
    let sha_doc_t0 = make_branch(&b_doc_t0, "docs/DESIGN.md", "# Design\nTypo fixed.\n");
    let pr_doc_t0 = register_pr_for_task(&t_doc_t0, 108, &b_doc_t0, sha_doc_t0.clone());
    let _ = worker_client
        .add_note(
            &t_doc_t0,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_doc_t0}"),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    let spawns_before_doc_t0 = fake_runner.spawns().len();
    daemon
        .reconcile(t0 + TimeDelta::minutes(2) + TimeDelta::seconds(10))
        .await
        .unwrap();
    assert_eq!(
        fake_runner.spawns().len(),
        spawns_before_doc_t0,
        "Tier 0 docs-only PR must NOT spawn an LLM review judge"
    );
    let standing_doc = state
        .standing_review_pass(&t_doc_t0)
        .await
        .unwrap()
        .expect("board-server must accept Tier 0 docs-only pass");
    assert!(
        standing_doc.text.contains("docs-only") && standing_doc.text.contains(&sha_doc_t0),
        "{}",
        standing_doc.text
    );
    let d_doc_t0 = user_client.task(&t_doc_t0).await.unwrap();
    user_client
        .update_task(
            &t_doc_t0,
            &UpdateTask {
                agent: None,
                version: d_doc_t0.task.version,
                status: Some(TaskStatus::Dropped),
                reason: Some("done testing tier0 docs case".into()),
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: None,
                auto: None,
                not_before: None,
                rank: None,
                owner: None,
                repo: None,
                weight: None,
                resource_units: None,
                requires: None,
                tolerations: None,
                conflict_keys: None,
                affinity: None,
                preferred_runner: None,
                size: None,
                cooled: None,
                before: None,
                after: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
                parent: None,
            },
        )
        .await
        .unwrap();

    // Case D: Size::M prompt-only PR (prompts/judges/review.md) -> excluded from Tier 0,
    // falls cleanly to Tier 1 Low (`thought_level = "low"`).
    let t_docs = create_review_task("Rewrite review guidance", Some(TaskSize::M)).await;
    let b_docs = format!("task/{t_docs}");
    let sha_docs = make_branch(
        &b_docs,
        "prompts/judges/review.md",
        "# Updated Review Prompt\n",
    );
    let pr_docs = register_pr_for_task(&t_docs, 104, &b_docs, sha_docs);
    let _ = worker_client
        .add_note(
            &t_docs,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_docs}"),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    assert_eq!(
        run_case(
            &mut daemon,
            &fake_runner,
            &user_client,
            t_docs,
            t0 + TimeDelta::minutes(3)
        )
        .await
        .as_deref(),
        Some("low"),
        "prompts/ PR must miss Tier 0 and fall to Tier 1 low"
    );

    // Case D2: Size::Xs PR with Checks::None (empty passed_checks) -> misses Tier 0,
    // falls cleanly to Tier 1 Low (`thought_level = "low"`).
    let t_no_ci = create_review_task("Tweak format helper", Some(TaskSize::Xs)).await;
    let b_no_ci = format!("task/{t_no_ci}");
    let sha_no_ci = make_branch(&b_no_ci, "src/lib.rs", "pub fn a() { 3; }\n");
    let pr_no_ci = register_pr_for_task(&t_no_ci, 105, &b_no_ci, sha_no_ci);
    pr_map
        .lock()
        .unwrap()
        .get_mut(&pr_no_ci)
        .unwrap()
        .passed_checks
        .clear();
    let _ = worker_client
        .add_note(
            &t_no_ci,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_no_ci}"),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    assert_eq!(
        run_case(
            &mut daemon,
            &fake_runner,
            &user_client,
            t_no_ci,
            t0 + TimeDelta::minutes(3) + TimeDelta::seconds(10)
        )
        .await
        .as_deref(),
        Some("low"),
        "Checks::None xs PR must miss Tier 0 and fall to Tier 1 low"
    );

    // Case D3: Size::Xs retry with prior `review: fail` -> misses Tier 0 and escalates to
    // Tier 2 Medium (`thought_level = "medium"`).
    let t_retry = create_review_task("Fix tiny retry helper", Some(TaskSize::Xs)).await;
    let b_retry = format!("task/{t_retry}");
    let sha_retry = make_branch(&b_retry, "src/lib.rs", "pub fn a() { 4; }\n");
    let pr_retry = register_pr_for_task(&t_retry, 106, &b_retry, sha_retry);
    let _ = worker_client
        .add_note(
            &t_retry,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_retry}"),
            },
        )
        .await
        .unwrap();
    let _ = review_client
        .add_note(
            &t_retry,
            &AddNote {
                agent: review_id.clone(),
                kind: NoteKind::Decision,
                text: "decision: review: fail. Fix edge case.".to_owned(),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    assert_eq!(
        run_case(
            &mut daemon,
            &fake_runner,
            &user_client,
            t_retry,
            t0 + TimeDelta::minutes(3) + TimeDelta::seconds(20)
        )
        .await
        .as_deref(),
        Some("medium"),
        "xs retry with prior review: fail must escalate to Tier 2 medium"
    );

    // Case D4: Size::Xs PR with >40 changed lines -> misses Tier 0, falls to Tier 1 Low.
    let t_big_xs = create_review_task("Add small helper table", Some(TaskSize::Xs)).await;
    let b_big_xs = format!("task/{t_big_xs}");
    let big_body = (0..45)
        .map(|i| format!("pub fn f{i}() {{}}\n"))
        .collect::<String>();
    let sha_big_xs = make_branch(&b_big_xs, "src/lib.rs", &big_body);
    let pr_big_xs = register_pr_for_task(&t_big_xs, 109, &b_big_xs, sha_big_xs);
    let _ = worker_client
        .add_note(
            &t_big_xs,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_big_xs}"),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    assert_eq!(
        run_case(
            &mut daemon,
            &fake_runner,
            &user_client,
            t_big_xs,
            t0 + TimeDelta::minutes(3) + TimeDelta::seconds(30)
        )
        .await
        .as_deref(),
        Some("low"),
        ">40 LOC xs PR must miss Tier 0 and fall to Tier 1 low"
    );

    // Case D5: Size::Xs PR with live-host acceptance -> misses Tier 0, falls to Tier 1 Low.
    let t_live = create_review_task("Adjust health timeout", Some(TaskSize::Xs)).await;
    let d_live = user_client.task(&t_live).await.unwrap();
    user_client
        .update_task(
            &t_live,
            &UpdateTask {
                agent: None,
                version: d_live.task.version,
                status: None,
                title: None,
                body: None,
                acceptance: Some("Verify on board-server via ssh after rollout".to_owned()),
                priority: None,
                blockers: None,
                blocked_reason: None,
                auto: None,
                not_before: None,
                rank: None,
                owner: None,
                reason: None,
                repo: None,
                weight: None,
                resource_units: None,
                requires: None,
                tolerations: None,
                conflict_keys: None,
                affinity: None,
                preferred_runner: None,
                size: None,
                cooled: None,
                before: None,
                after: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
                parent: None,
            },
        )
        .await
        .unwrap();
    let b_live = format!("task/{t_live}");
    let sha_live = make_branch(&b_live, "src/lib.rs", "pub fn a() { 5; }\n");
    let pr_live = register_pr_for_task(&t_live, 110, &b_live, sha_live);
    let _ = worker_client
        .add_note(
            &t_live,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_live}"),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    assert_eq!(
        run_case(
            &mut daemon,
            &fake_runner,
            &user_client,
            t_live,
            t0 + TimeDelta::minutes(3) + TimeDelta::seconds(40)
        )
        .await
        .as_deref(),
        Some("low"),
        "live-host acceptance xs PR must miss Tier 0 and fall to Tier 1 low"
    );

    // Case D6: Size::Xs task with `pr: none` -> misses Tier 0, falls to Tier 1 Low.
    let t_pr_none = create_review_task("Record board decision", Some(TaskSize::Xs)).await;
    let _ = worker_client
        .add_note(
            &t_pr_none,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: "pr: none".to_owned(),
            },
        )
        .await
        .unwrap();
    park_worker_idle().await;
    assert_eq!(
        run_case(
            &mut daemon,
            &fake_runner,
            &user_client,
            t_pr_none,
            t0 + TimeDelta::minutes(3) + TimeDelta::seconds(50)
        )
        .await
        .as_deref(),
        Some("low"),
        "pr: none xs task must miss Tier 0 and fall to Tier 1 low"
    );

    // Case E: After-merge verification review -> thought_level = "medium".
    let t_after = create_review_task("Harden OAuth service", Some(TaskSize::L)).await;
    park_worker_idle().await;
    let prev_run = admin_client
        .create_run(&CreateRun {
            task_id: Some(t_after.clone()),
            board: Some("factory".parse().unwrap()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: dev.clone(),
            runner: "acp".into(),
            agent_id: Some(review_id.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(300),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("review".into()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: vec![],
        })
        .await
        .unwrap();
    let pass_note = review_client
        .add_note(
            &t_after,
            &AddNote {
                agent: review_id.clone(),
                kind: NoteKind::Decision,
                text: "review: pass. Clean.\npr: none\nafter merge: verify live metrics".into(),
            },
        )
        .await
        .unwrap();
    admin_client
        .update_run(
            &prev_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();
    admin_client
        .add_note(
            &t_after,
            &AddNote {
                agent: dispatch_id.clone(),
                kind: NoteKind::Note,
                text: format!(
                    "{} review pass #{}. pr: none; merge_commit: {main_sha}.\nafter merge: verify live metrics",
                    judges::AFTER_MERGE_READY_NOTE,
                    pass_note.id
                ),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        run_case(
            &mut daemon,
            &fake_runner,
            &user_client,
            t_after,
            t0 + TimeDelta::minutes(4)
        )
        .await
        .as_deref(),
        Some("medium"),
        "after-merge verification review must downgrade to medium"
    );

    state.shutdown();
    server_handle.abort();
}

/// End-to-end pull-dispatch test for deterministic `git patch-id` review carryover:
/// 1. A non-Tier-0 (`Size::M`) code PR previously passed at `H1` (with an `after merge:`
///    line), then voided and re-parked after a clean `origin/main` merge to `H2` with
///    identical `git patch-id --stable` and passing CI -> carries forward `review: pass`
///    at $0 LLM spawns, preserves `after merge:`, is accepted as `standing_review_pass` by
///    `board-server`, and advances straight to `RunKind::Merge`.
/// 2. A second previously-passed PR whose `H2` includes a new non-merge code edit ->
///    does NOT carry forward and spawns a normal LLM Review judge.
#[tokio::test]
async fn pull_dispatch_patch_id_review_carryover_advances_clean_rebase_and_falls_back_on_edits() {
    use board_proto::{
        AgentRole, CreateBoard, CreateRun, CreateTask, Priority, RegisterAgent, RunOrigin, Runtime,
        TaskSize, UpdateTask,
    };
    use board_server::{AppState, Db, ManualClock, ServerConfig};
    use tokio::net::TcpListener;

    struct MapGh(Arc<std::sync::Mutex<BTreeMap<String, crate::gh::PullRequest>>>);
    impl crate::gh::Gh for MapGh {
        fn view<'a>(
            &'a self,
            _project: &'a Path,
            pr: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::PullRequest>> {
            let found = self.0.lock().unwrap().get(pr).cloned();
            let pr = pr.to_owned();
            Box::pin(async move { found.ok_or_else(|| anyhow::anyhow!("unknown PR {pr}")) })
        }
        fn ready<'a>(&'a self, _project: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<()>> {
            if let Some(entry) = self.0.lock().unwrap().get_mut(pr) {
                entry.draft = false;
            }
            Box::pin(async { Ok(()) })
        }
        fn update_branch<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
            Box::pin(async { Ok(crate::gh::Updated::Done) })
        }
        fn merge<'a>(
            &'a self,
            _project: &'a Path,
            pr: &'a str,
            _head: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
            if let Some(entry) = self.0.lock().unwrap().get_mut(pr) {
                entry.state = PrState::Merged;
                entry.merge_commit = Some("8888888888888888888888888888888888888888".to_owned());
            }
            Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
        }
        fn commit_check_status<'a>(
            &'a self,
            _project: &'a Path,
            _pr_url: Option<&'a str>,
            _sha: &'a str,
            _check_name: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::Checks>> {
            Box::pin(async { Ok(crate::gh::Checks::Passed) })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server.db");
    let db = Db::open(&db_path).unwrap();
    let t0: Timestamp = "2026-12-25T14:00:00Z".parse().unwrap();
    let clock = Arc::new(ManualClock::new(t0));
    let state = AppState::new(db, &ServerConfig::new(db_path), clock);
    let dev: DeviceName = "mac-carryover".parse().unwrap();
    let token = state.create_device(&dev, true).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let srv_state = state.clone();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(srv_state)).await;
    });

    let client_as =
        |agent: Option<AgentId>| Client::new(&base_url, token.clone(), agent, None).unwrap();
    let worker_id: AgentId = "claude:worker-co".parse().unwrap();
    let review_id: AgentId = "antigravity:judge-co".parse().unwrap();
    let dispatch_id: AgentId = format!("dispatch:{dev}").parse().unwrap();
    let admin_client = client_as(Some(dispatch_id.clone()));
    let worker_client = client_as(Some(worker_id.clone()));
    let review_client = client_as(Some(review_id.clone()));
    let user_client = client_as(None);

    for (c, id, role) in [
        (&worker_client, &worker_id, AgentRole::Worker),
        (&review_client, &review_id, AgentRole::Worker),
        (&admin_client, &dispatch_id, AgentRole::Coordinator),
    ] {
        c.register(&RegisterAgent {
            id: id.clone(),
            device: dev.clone(),
            runtime: Runtime::Antigravity,
            role,
            repo: Some("github.com/o/r".into()),
            branch: None,
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    }
    admin_client
        .create_board(&CreateBoard {
            slug: "factory".parse().unwrap(),
            title: "Factory".into(),
            goal: String::new(),
            repos: vec!["github.com/o/r".into()],
            autopilot: true,
            home_devices: vec![dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    // Set up real local git repo + bare origin.
    let origin = dir.path().join("origin.git");
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&origin).unwrap();
    std::fs::create_dir_all(&repo_dir).unwrap();
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    run_git(&origin, &["init", "--bare", "-b", "main"]);
    run_git(&repo_dir, &["init", "-b", "main"]);
    run_git(
        &repo_dir,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::create_dir_all(repo_dir.join("src")).unwrap();
    let orig_engine = (1..=25)
        .map(|i| format!("pub fn step_{i}() -> usize {{ {i} }}\n"))
        .collect::<String>();
    std::fs::write(repo_dir.join("src/engine.rs"), &orig_engine).unwrap();
    std::fs::write(
        repo_dir.join("src/util.rs"),
        "pub fn util() -> usize { 1 }\n",
    )
    .unwrap();
    run_git(&repo_dir, &["add", "."]);
    run_git(&repo_dir, &["commit", "-m", "init"]);
    run_git(&repo_dir, &["push", "-u", "origin", "main"]);

    // Configure daemon with adaptive_review_effort = false to prove patch-id carryover
    // works unconditionally on all task sizes regardless of Tier 0 settings.
    let mut daemon_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        adaptive_review_effort: Some(false),
        ..Config::default()
    };
    daemon_cfg
        .projects
        .insert("github.com/o/r".into(), repo_dir.clone());
    let pr_map: Arc<std::sync::Mutex<BTreeMap<String, crate::gh::PullRequest>>> =
        Arc::new(std::sync::Mutex::new(BTreeMap::new()));
    let fake_runner = crate::runner::FakeRunner::new("acp");
    let ctx = Ctx {
        home: Home::at(dir.path().join("home")),
        config: daemon_cfg,
        client: client_as(None),
        device: dev.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None))
        .with_runner(fake_runner.clone())
        .with_gh(MapGh(Arc::clone(&pr_map)));
    daemon.send_heartbeat(t0).await.unwrap();

    let park_worker_idle = || {
        let worker_client = worker_client.clone();
        let worker_id = worker_id.clone();
        async move {
            worker_client
                .set_state(
                    &worker_id,
                    &board_proto::AgentStateUpdate {
                        state: AgentState::Idle,
                        paused_until: None,
                        said: None,
                        token_usage: None,
                        stop: None,
                    },
                )
                .await
                .unwrap();
        }
    };

    // Helper: create a Size::M task, pass it at H1 via registered Review run, void/reopen,
    // update PR to H2, and park in review.
    let setup_prior_pass_then_reopen =
        |title: &str, pr_num: u32, h1: &str, after_merge: Option<&str>| {
            let worker_client = worker_client.clone();
            let admin_client = admin_client.clone();
            let review_client = review_client.clone();
            let worker_id = worker_id.clone();
            let review_id = review_id.clone();
            let dispatch_id = dispatch_id.clone();
            let dev = dev.clone();
            let title = title.to_owned();
            let h1 = h1.to_owned();
            let after_merge = after_merge.map(str::to_owned);
            async move {
                let pr_url = format!("https://github.com/o/r/pull/{pr_num}");
                let created = worker_client
                    .create_task(&CreateTask {
                        agent: worker_id.clone(),
                        board: "factory".parse().unwrap(),
                        title,
                        body: String::new(),
                        acceptance: String::new(),
                        priority: Priority::P2,
                        parent: None,
                        blockers: vec![],
                        auto: Some(true),
                        claim: true,
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        repo: Some("github.com/o/r".into()),
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        origin: None,
                        size: Some(TaskSize::M),
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap();
                worker_client
                    .update_task(
                        &created.id,
                        &UpdateTask {
                            agent: Some(worker_id.clone().into()),
                            version: created.version,
                            status: Some(TaskStatus::Review),
                            reason: None,
                            title: None,
                            body: None,
                            acceptance: None,
                            priority: None,
                            blockers: None,
                            blocked_reason: None,
                            auto: None,
                            not_before: None,
                            rank: None,
                            owner: None,
                            repo: None,
                            weight: None,
                            resource_units: None,
                            requires: None,
                            tolerations: None,
                            conflict_keys: None,
                            affinity: None,
                            preferred_runner: None,
                            size: None,
                            cooled: None,
                            before: None,
                            after: None,
                            expedited: None,
                            wait_for_device: None,
                            proposal: None,
                            parent: None,
                        },
                    )
                    .await
                    .unwrap();
                let prev_run = admin_client
                    .create_run(&CreateRun {
                        task_id: Some(created.id.clone()),
                        board: Some("factory".parse().unwrap()),
                        kind: RunKind::Review,
                        origin: RunOrigin::Managed,
                        device: dev,
                        runner: "acp".into(),
                        agent_id: Some(review_id.clone()),
                        state: Some(RunState::Running),
                        lease_ttl_secs: Some(300),
                        lease_expires_at: None,
                        worktree_branch: None,
                        cwd: None,
                        title: Some("review".into()),
                        attach_hint: None,
                        cost_units: 2,
                        policy_version: None,
                        conflict_keys: vec![],
                    })
                    .await
                    .unwrap();
                let mut pass_text = format!(
                    "decision: review: pass. Thorough review on H1.\npr: {pr_url}\nheadRefOid: {h1}\ncheck: cargo test --workspace => 0"
                );
                if let Some(am) = after_merge {
                    pass_text.push_str(&format!("\nafter merge: {am}"));
                }
                review_client
                    .add_note(
                        &created.id,
                        &AddNote {
                            agent: review_id,
                            kind: NoteKind::Decision,
                            text: pass_text,
                        },
                    )
                    .await
                    .unwrap();
                admin_client
                    .update_run(
                        &prev_run.id,
                        &UpdateRun {
                            state: Some(RunState::Succeeded),
                            ..UpdateRun::default()
                        },
                    )
                    .await
                    .unwrap();
                // Simulate dispatcher voiding pass and worker re-parking after branch update.
                admin_client
                    .add_note(
                        &created.id,
                        &AddNote {
                            agent: dispatch_id,
                            kind: NoteKind::Decision,
                            text: "decision: review: void. Reopened for branch update.".into(),
                        },
                    )
                    .await
                    .unwrap();
                admin_client
                    .task_action(&created.id, "release")
                    .await
                    .unwrap();
                worker_client
                    .task_action(&created.id, "claim")
                    .await
                    .unwrap();
                worker_client
                    .add_note(
                        &created.id,
                        &AddNote {
                            agent: worker_id.clone(),
                            kind: NoteKind::Note,
                            text: format!("pr: {pr_url}"),
                        },
                    )
                    .await
                    .unwrap();
                let d_cur = worker_client.task(&created.id).await.unwrap();
                worker_client
                    .update_task(
                        &created.id,
                        &UpdateTask {
                            agent: Some(worker_id.into()),
                            version: d_cur.task.version,
                            status: Some(TaskStatus::Review),
                            reason: None,
                            title: None,
                            body: None,
                            acceptance: None,
                            priority: None,
                            blockers: None,
                            blocked_reason: None,
                            auto: None,
                            not_before: None,
                            rank: None,
                            owner: None,
                            repo: None,
                            weight: None,
                            resource_units: None,
                            requires: None,
                            tolerations: None,
                            conflict_keys: None,
                            affinity: None,
                            preferred_runner: None,
                            size: None,
                            cooled: None,
                            before: None,
                            after: None,
                            expedited: None,
                            wait_for_device: None,
                            proposal: None,
                            parent: None,
                        },
                    )
                    .await
                    .unwrap();
                (created.id, pr_url)
            }
        };

    // --- Case 1a: Clean origin/main merge (no after-merge checks) -> $0 carryover + Merge + Done!
    run_git(&repo_dir, &["checkout", "-b", "task/carry-done", "main"]);
    std::fs::write(
        repo_dir.join("src/engine.rs"),
        orig_engine.replace(
            "pub fn step_22() -> usize { 22 }",
            "pub fn step_22() -> usize { 220 }",
        ),
    )
    .unwrap();
    run_git(&repo_dir, &["add", "src/engine.rs"]);
    run_git(&repo_dir, &["commit", "-m", "feat: update step_22"]);
    let h1_done = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    run_git(&repo_dir, &["push", "-u", "origin", "task/carry-done"]);

    // --- Case 1b: Clean origin/main merge WITH `after merge:` line -> $0 pre-merge carryover,
    //     preserves `after merge:`, merges PR, and hands off only to after-merge verification.
    run_git(&repo_dir, &["checkout", "-b", "task/carry-clean", "main"]);
    std::fs::write(
        repo_dir.join("src/engine.rs"),
        orig_engine.replace(
            "pub fn step_20() -> usize { 20 }",
            "pub fn step_20() -> usize { 200 }",
        ),
    )
    .unwrap();
    run_git(&repo_dir, &["add", "src/engine.rs"]);
    run_git(&repo_dir, &["commit", "-m", "feat: update step_20"]);
    let h1_clean = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    run_git(&repo_dir, &["push", "-u", "origin", "task/carry-clean"]);

    // Advance origin/main cleanly (line shift + unrelated file).
    run_git(&repo_dir, &["checkout", "main"]);
    std::fs::write(
        repo_dir.join("src/util.rs"),
        "pub fn util() -> usize { 99 }\n",
    )
    .unwrap();
    std::fs::write(
        repo_dir.join("src/engine.rs"),
        format!("// header 1\n// header 2\n{orig_engine}"),
    )
    .unwrap();
    run_git(&repo_dir, &["add", "."]);
    run_git(
        &repo_dir,
        &["commit", "-m", "main: shift lines and update util"],
    );
    run_git(&repo_dir, &["push", "origin", "main"]);

    // Clean merge of origin/main into both PR branches -> H2.
    run_git(&repo_dir, &["checkout", "task/carry-done"]);
    run_git(&repo_dir, &["merge", "--no-edit", "origin/main"]);
    let h2_done = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    run_git(&repo_dir, &["push", "origin", "task/carry-done"]);

    run_git(&repo_dir, &["checkout", "task/carry-clean"]);
    run_git(&repo_dir, &["merge", "--no-edit", "origin/main"]);
    let h2_clean = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    run_git(&repo_dir, &["push", "origin", "task/carry-clean"]);
    run_git(&repo_dir, &["checkout", "main"]);

    let (t_done, pr_done) =
        setup_prior_pass_then_reopen("Refactor engine step 22", 200, &h1_done, None).await;
    pr_map.lock().unwrap().insert(
        pr_done.clone(),
        crate::gh::PullRequest {
            url: pr_done.clone(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/carry-done".to_owned(),
            head_oid: h2_done.clone(),
            cross_repository: false,
            merge_commit: None,
            merge_state: crate::gh::MergeState::Clean,
            draft_mergeable: false,
            review_decision: crate::gh::ReviewDecision::None,
            checks: crate::gh::Checks::Passed,
            passed_checks: vec!["rust".to_owned()],
            billing_refused_checks: Vec::new(),
        },
    );
    park_worker_idle().await;

    let spawns_before_done = fake_runner.spawns().len();
    daemon.reconcile(t0 + TimeDelta::seconds(5)).await.unwrap();
    assert_eq!(
        fake_runner.spawns().len(),
        spawns_before_done,
        "clean rebase without after-merge checks must carry forward, merge, and finish Done at 0 LLM spawns"
    );
    let d_done = user_client.task(&t_done).await.unwrap();
    assert_eq!(
        d_done.task.status,
        TaskStatus::Done,
        "clean rebase carryover must advance straight through Merge to Done"
    );
    let done_pass = d_done
        .notes
        .iter()
        .find(|n| {
            n.kind == NoteKind::Decision && n.text.contains(judges::PATCH_ID_CARRYOVER_MARKER)
        })
        .expect("Trail Rule patch-id carryover note must be recorded");
    assert!(done_pass.text.contains(&h1_done), "{}", done_pass.text);
    assert!(done_pass.text.contains(&h2_done), "{}", done_pass.text);
    assert!(done_pass.text.contains("patch_id: "), "{}", done_pass.text);

    let (t_clean, pr_clean) = setup_prior_pass_then_reopen(
        "Refactor engine step 20",
        201,
        &h1_clean,
        Some("verify metrics on prod"),
    )
    .await;
    pr_map.lock().unwrap().insert(
        pr_clean.clone(),
        crate::gh::PullRequest {
            url: pr_clean.clone(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/carry-clean".to_owned(),
            head_oid: h2_clean.clone(),
            cross_repository: false,
            merge_commit: None,
            merge_state: crate::gh::MergeState::Clean,
            draft_mergeable: false,
            review_decision: crate::gh::ReviewDecision::None,
            checks: crate::gh::Checks::Passed,
            passed_checks: vec!["rust".to_owned()],
            billing_refused_checks: Vec::new(),
        },
    );
    park_worker_idle().await;

    let spawns_before = fake_runner.spawns().len();
    daemon.reconcile(t0 + TimeDelta::seconds(10)).await.unwrap();
    let after_spawns = fake_runner.spawns();
    assert_eq!(
        after_spawns.len(),
        spawns_before + 1,
        "clean rebase with after-merge check must skip pre-merge LLM and spawn only after-merge judge"
    );
    assert!(
        after_spawns[spawns_before]
            .spec
            .title
            .starts_with("after-merge "),
        "the single spawned judge must be the after-merge judge, got {:?}",
        after_spawns[spawns_before].spec.title
    );
    let standing = state
        .standing_review_pass(&t_clean)
        .await
        .unwrap()
        .expect("board-server must accept carried-forward review: pass");
    assert!(
        standing.text.contains(judges::PATCH_ID_CARRYOVER_MARKER),
        "{}",
        standing.text
    );
    assert!(standing.text.contains(&h1_clean), "{}", standing.text);
    assert!(standing.text.contains(&h2_clean), "{}", standing.text);
    assert!(standing.text.contains("patch_id: "), "{}", standing.text);
    assert_eq!(
        judges::after_merge_checks(&standing.text),
        vec!["verify metrics on prod".to_owned()],
        "carried-forward review: pass must preserve after merge: lines"
    );
    // Because PR was clean & non-draft, the same reconcile tick merged it and recorded
    // AFTER_MERGE_READY_NOTE!
    assert_eq!(
        pr_map.lock().unwrap().get(&pr_clean).unwrap().state,
        PrState::Merged,
        "carried-forward pass must advance directly to Merge"
    );
    let d_clean = user_client.task(&t_clean).await.unwrap();
    assert!(
        judges::has_after_merge_ready_note_after(&d_clean, standing.id),
        "preserved after merge: lines must trigger AFTER_MERGE_READY_NOTE after merge"
    );
    // Cancel the spawned after-merge run and drop t_clean before Case 2.
    let am_run_id: RunId = after_spawns[spawns_before].spec.run_id.parse().unwrap();
    user_client
        .update_run(
            &am_run_id,
            &UpdateRun {
                state: Some(RunState::Cancelled),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();
    let _ = daemon.db().update_local_run_state(
        am_run_id.as_str(),
        LocalRunState::Cancelled,
        None,
        t0 + TimeDelta::seconds(11),
    );
    let _ = daemon.db().remove_resource(&format!("run:{am_run_id}"));
    user_client
        .update_task(
            &t_clean,
            &UpdateTask {
                agent: None,
                version: d_clean.task.version,
                status: Some(TaskStatus::Dropped),
                reason: Some("done testing case 1".into()),
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: None,
                auto: None,
                not_before: None,
                rank: None,
                owner: None,
                repo: None,
                weight: None,
                resource_units: None,
                requires: None,
                tolerations: None,
                conflict_keys: None,
                affinity: None,
                preferred_runner: None,
                size: None,
                cooled: None,
                before: None,
                after: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
                parent: None,
            },
        )
        .await
        .unwrap();

    // --- Case 2: New non-merge commit on top of H1 -> MUST spawn LLM Review!
    run_git(&repo_dir, &["checkout", "-b", "task/carry-edited", "main"]);
    let cur_engine = std::fs::read_to_string(repo_dir.join("src/engine.rs")).unwrap();
    std::fs::write(
        repo_dir.join("src/engine.rs"),
        cur_engine.replace(
            "pub fn step_15() -> usize { 15 }",
            "pub fn step_15() -> usize { 150 }",
        ),
    )
    .unwrap();
    run_git(&repo_dir, &["add", "src/engine.rs"]);
    run_git(&repo_dir, &["commit", "-m", "feat: update step_15"]);
    let h1_edit = run_git(&repo_dir, &["rev-parse", "HEAD"]);

    // Add a real new non-merge commit -> H2.
    std::fs::write(
        repo_dir.join("src/engine.rs"),
        cur_engine.replace(
            "pub fn step_15() -> usize { 15 }",
            "pub fn step_15() -> usize { 151 }",
        ),
    )
    .unwrap();
    run_git(&repo_dir, &["add", "src/engine.rs"]);
    run_git(&repo_dir, &["commit", "-m", "fix: tweak step_15"]);
    let h2_edit = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    run_git(&repo_dir, &["push", "-u", "origin", "task/carry-edited"]);
    run_git(&repo_dir, &["checkout", "main"]);

    let (_t_edit, pr_edit) =
        setup_prior_pass_then_reopen("Refactor engine step 15", 202, &h1_edit, None).await;
    pr_map.lock().unwrap().insert(
        pr_edit.clone(),
        crate::gh::PullRequest {
            url: pr_edit.clone(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/carry-edited".to_owned(),
            head_oid: h2_edit,
            cross_repository: false,
            merge_commit: None,
            merge_state: crate::gh::MergeState::Clean,
            draft_mergeable: false,
            review_decision: crate::gh::ReviewDecision::None,
            checks: crate::gh::Checks::Passed,
            passed_checks: vec!["rust".to_owned()],
            billing_refused_checks: Vec::new(),
        },
    );
    park_worker_idle().await;

    let spawns_before_edit = fake_runner.spawns().len();
    daemon.reconcile(t0 + TimeDelta::seconds(20)).await.unwrap();
    assert_eq!(
        fake_runner.spawns().len(),
        spawns_before_edit + 1,
        "new non-merge commit must NOT carry forward and must spawn an LLM Review judge"
    );

    state.shutdown();
    server_handle.abort();
}

#[tokio::test]
async fn review_dispatch_paths_ignore_unrelated_pr_urls_and_preserve_own_pr() {
    use board_proto::{
        AddNote, CreateBoard, CreateTask, EvidenceKind, NoteKind, Priority, RegisterAgent,
        UpdateTask,
    };
    use board_server::{AppState, Db, ManualClock, ServerConfig};
    use tokio::net::TcpListener;

    let pr_map: Arc<std::sync::Mutex<BTreeMap<String, crate::gh::PullRequest>>> =
        Arc::new(std::sync::Mutex::new(BTreeMap::new()));

    struct MapGh(Arc<std::sync::Mutex<BTreeMap<String, crate::gh::PullRequest>>>);

    impl Gh for MapGh {
        fn view<'a>(
            &'a self,
            _project: &'a Path,
            url: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::PullRequest>> {
            let found = self.0.lock().unwrap().get(url).cloned();
            let url = url.to_owned();
            Box::pin(async move { found.ok_or_else(|| anyhow::anyhow!("unknown test PR {url}")) })
        }

        fn ready<'a>(&'a self, _project: &'a Path, _pr: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn update_branch<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
            Box::pin(async { Ok(crate::gh::Updated::Done) })
        }

        fn merge<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
            _head: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
            Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server.db");
    let db = Db::open(&db_path).unwrap();
    let t0: Timestamp = "2026-11-27T10:00:00Z".parse().unwrap();
    let t_after_wait = t0 + TimeDelta::minutes(5);
    let clock = Arc::new(ManualClock::new(t0));
    let state = AppState::new(db, &ServerConfig::new(db_path), clock);
    let dev: DeviceName = "mac-review".parse().unwrap();
    let token = state.create_device(&dev, true).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let srv_state = state.clone();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(srv_state)).await;
    });

    let client_as =
        |agent: Option<AgentId>| Client::new(&base_url, token.clone(), agent, None).unwrap();
    let worker_id: AgentId = "t3:worker-vps".parse().unwrap();
    let dispatch_id: AgentId = format!("dispatch:{dev}").parse().unwrap();
    let admin_client = client_as(Some(dispatch_id.clone()));
    let worker_client = client_as(Some(worker_id.clone()));
    for (c, id, role) in [
        (&worker_client, &worker_id, AgentRole::Worker),
        (&admin_client, &dispatch_id, AgentRole::Coordinator),
    ] {
        c.register(&RegisterAgent {
            id: id.clone(),
            device: dev.clone(),
            runtime: Runtime::Antigravity,
            role,
            repo: Some("github.com/example/infra".into()),
            branch: None,
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    }

    let board = admin_client
        .create_board(&CreateBoard {
            slug: "vps".parse().unwrap(),
            title: "VPS".into(),
            goal: String::new(),
            repos: vec!["github.com/example/infra".into()],
            autopilot: true,
            home_devices: vec![dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    // Create two tasks: vps-1 (the task under review, no PR of its own) and vps-2 (another
    // task that owns PR #138 on `task/vps-2`), plus vps-3 (has its own PR #140 on
    // `task/vps-3`).
    let create_review_task = |title: &str| {
        let worker_client = worker_client.clone();
        let worker_id = worker_id.clone();
        let title = title.to_owned();
        async move {
            let task = worker_client
                .create_task(&CreateTask {
                    agent: worker_id.clone(),
                    board: "vps".parse().unwrap(),
                    parent: None,
                    title,
                    body: "body".into(),
                    acceptance: "check".into(),
                    priority: Priority::P3,
                    blockers: Vec::new(),
                    auto: Some(true),
                    claim: true,
                    not_before: None,
                    rank: None,
                    rank_top: false,
                    repo: Some("github.com/example/infra".into()),
                    weight: None,
                    resource_units: None,
                    requires: vec![],
                    tolerations: vec![],
                    conflict_keys: vec![],
                    affinity: None,
                    preferred_runner: None,
                    origin: None,
                    size: None,
                    before: None,
                    after: None,
                    expedited: None,
                    wait_for_device: None,
                    proposal: None,
                })
                .await
                .unwrap();
            worker_client
                .update_task(
                    &task.id,
                    &UpdateTask {
                        agent: Some(worker_id.clone().into()),
                        version: task.version,
                        status: Some(TaskStatus::Review),
                        title: None,
                        body: None,
                        acceptance: None,
                        priority: None,
                        blockers: None,
                        blocked_reason: None,
                        auto: None,
                        not_before: None,
                        rank: None,
                        owner: None,
                        reason: None,
                        repo: None,
                        weight: None,
                        resource_units: None,
                        requires: None,
                        tolerations: None,
                        conflict_keys: None,
                        affinity: None,
                        preferred_runner: None,
                        size: None,
                        cooled: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                        parent: None,
                    },
                )
                .await
                .unwrap();
            task.id
        }
    };
    let t_no_pr = create_review_task("Reboot verification without PR").await;
    let t_other = create_review_task("Kernel upgrade owning PR #138").await;
    let t_own_pr = create_review_task("Own code change owning PR #140").await;

    let pr_other_url = "https://github.com/example/infra/pull/138";
    let pr_own_url = "https://github.com/example/infra/pull/140";
    let other_branch = crate::worktree::worker_branch(&t_other);
    let own_branch = crate::worktree::worker_branch(&t_own_pr);

    // Set up a real local git repository + bare origin with `main`, `task/vps-2`, and
    // `task/vps-3` (and NO `task/vps-1`).
    let origin = dir.path().join("origin.git");
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&origin).unwrap();
    std::fs::create_dir_all(&repo_dir).unwrap();
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    run_git(&origin, &["init", "--bare", "-b", "main"]);
    run_git(&repo_dir, &["init", "-b", "main"]);
    run_git(
        &repo_dir,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::write(repo_dir.join("README.md"), "# vps\n").unwrap();
    run_git(&repo_dir, &["add", "."]);
    run_git(&repo_dir, &["commit", "-m", "init"]);
    run_git(&repo_dir, &["push", "-u", "origin", "main"]);

    run_git(&repo_dir, &["checkout", "-b", &other_branch, "main"]);
    std::fs::write(repo_dir.join("kernel.txt"), "6.12.118\n").unwrap();
    run_git(&repo_dir, &["add", "."]);
    run_git(&repo_dir, &["commit", "-m", "other task commit"]);
    let other_oid = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    run_git(&repo_dir, &["push", "-u", "origin", &other_branch]);

    run_git(&repo_dir, &["checkout", "-b", &own_branch, "main"]);
    std::fs::write(repo_dir.join("own.txt"), "own change\n").unwrap();
    run_git(&repo_dir, &["add", "."]);
    run_git(&repo_dir, &["commit", "-m", "own task commit"]);
    let own_oid = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    run_git(&repo_dir, &["push", "-u", "origin", &own_branch]);
    run_git(&repo_dir, &["checkout", "main"]);
    run_git(&repo_dir, &["branch", "-D", &other_branch]);
    run_git(&repo_dir, &["branch", "-D", &own_branch]);

    // Mark the other task's PR as CONFLICTING to also prove review dispatch neither checks
    // it out nor bounces `t_no_pr` for conflict rework on another task's PR.
    pr_map.lock().unwrap().insert(
        pr_other_url.to_owned(),
        crate::gh::PullRequest {
            url: pr_other_url.to_owned(),
            state: PrState::Open,
            draft: true,
            base_ref: "main".to_owned(),
            head_ref: other_branch.clone(),
            head_oid: other_oid,
            cross_repository: false,
            merge_commit: None,
            merge_state: crate::gh::MergeState::Conflict,
            draft_mergeable: false,
            review_decision: crate::gh::ReviewDecision::None,
            checks: crate::gh::Checks::Passed,
            passed_checks: Vec::new(),
            billing_refused_checks: Vec::new(),
        },
    );
    pr_map.lock().unwrap().insert(
        pr_own_url.to_owned(),
        crate::gh::PullRequest {
            url: pr_own_url.to_owned(),
            state: PrState::Open,
            draft: true,
            base_ref: "main".to_owned(),
            head_ref: own_branch.clone(),
            head_oid: own_oid,
            cross_repository: false,
            merge_commit: None,
            merge_state: crate::gh::MergeState::Clean,
            draft_mergeable: false,
            review_decision: crate::gh::ReviewDecision::None,
            checks: crate::gh::Checks::Passed,
            passed_checks: Vec::new(),
            billing_refused_checks: Vec::new(),
        },
    );

    // t_no_pr: worker note cites t_other's PR URL as provenance only (no PR of its own).
    worker_client
        .add_note(
            &t_no_pr,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!(
                    "Verified reboot on board-host (6.12.118+deb13-amd64, {t_other} note #12420, PR {pr_other_url})."
                ),
            },
        )
        .await
        .unwrap();

    // t_own_pr: worker note cites its own PR AND also mentions t_other's PR as provenance.
    worker_client
        .add_note(
            &t_own_pr,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!(
                    "Opened draft PR {pr_own_url} (follows {t_other} PR {pr_other_url})."
                ),
            },
        )
        .await
        .unwrap();

    let fake_runner = crate::runner::FakeRunner::new("t3");
    let mut daemon_cfg = Config::default();
    daemon_cfg
        .projects
        .insert("github.com/example/infra".into(), repo_dir.clone());
    let ctx = Ctx {
        home: Home::at(dir.path().join("home")),
        config: daemon_cfg,
        client: client_as(None),
        device: dev.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None))
        .with_runner(fake_runner.clone())
        .with_gh(MapGh(Arc::clone(&pr_map)));

    let detail_no_pr = admin_client.task(&t_no_pr).await.unwrap();
    let detail_own_pr = admin_client.task(&t_own_pr).await.unwrap();

    // Path 1: `prepare_claimed_review_worktree` (pull-dispatch review path).
    match daemon
        .prepare_claimed_review_worktree(
            &board,
            &detail_no_pr,
            Some("github.com/example/infra"),
            &repo_dir,
            t_after_wait,
        )
        .await
        .unwrap()
    {
        ReviewPrep::Ready(Some(wt), Some(note), pr_view) => {
            assert_eq!(
                wt.base, "origin/main",
                "no-PR task citing another task's PR must start on default base, not {other_branch}"
            );
            assert!(
                pr_view.is_none(),
                "unrelated PR view must not be attached to no-PR task"
            );
            assert!(note.contains("origin/main"), "unexpected note: {note}");
        }
        other => panic!("expected Ready on default base for no-PR task, got {other:?}"),
    }

    match daemon
        .prepare_claimed_review_worktree(
            &board,
            &detail_own_pr,
            Some("github.com/example/infra"),
            &repo_dir,
            t_after_wait,
        )
        .await
        .unwrap()
    {
        ReviewPrep::Ready(Some(wt), None, Some(pr_view)) => {
            assert_eq!(wt.base, format!("origin/{own_branch}"));
            assert_eq!(pr_view.url, pr_own_url);
        }
        other => panic!("expected Ready on own PR branch, got {other:?}"),
    }

    // Explicit `pr:` line or structured `EvidenceKind::Pr` on `t_no_pr` still selects the
    // named PR (e.g. a shared PR). Switch PR #138 to Clean first and confirm the free-form
    // provenance citation STILL ignores PR #138 (does not check out `origin/task/vps-2`).
    pr_map
        .lock()
        .unwrap()
        .get_mut(pr_other_url)
        .unwrap()
        .merge_state = crate::gh::MergeState::Clean;
    match daemon
        .prepare_claimed_review_worktree(
            &board,
            &detail_no_pr,
            Some("github.com/example/infra"),
            &repo_dir,
            t_after_wait,
        )
        .await
        .unwrap()
    {
        ReviewPrep::Ready(Some(wt), Some(_), None) => {
            assert_eq!(
                wt.base, "origin/main",
                "clean unrelated PR cited as provenance must not be checked out"
            );
        }
        other => panic!("expected Ready on default base for clean unrelated PR, got {other:?}"),
    }
    let mut detail_explicit_ev = detail_no_pr.clone();
    detail_explicit_ev.evidence.push(board_proto::Evidence {
        kind: EvidenceKind::Pr,
        value: pr_other_url.to_owned(),
        exit_code: None,
        agent: worker_id.clone(),
        at: t_after_wait,
    });
    match daemon
        .prepare_claimed_review_worktree(
            &board,
            &detail_explicit_ev,
            Some("github.com/example/infra"),
            &repo_dir,
            t_after_wait,
        )
        .await
        .unwrap()
    {
        ReviewPrep::Ready(Some(wt), None, Some(pr_view)) => {
            assert_eq!(wt.base, format!("origin/{other_branch}"));
            assert_eq!(pr_view.url, pr_other_url);
        }
        other => panic!("expected Ready on explicit PR evidence branch, got {other:?}"),
    }

    // Worker worktree reuse (`prepare_worker_worktree`) also ignores another task's open PR
    // cited only as provenance.
    let worker_wt = daemon
        .prepare_worker_worktree(
            &board,
            Some(&detail_no_pr),
            &t_no_pr,
            None,
            &repo_dir,
            None,
            t_after_wait,
        )
        .await
        .unwrap()
        .expect("worker worktree");
    assert_eq!(
        worker_wt.worktree.base, "origin/main",
        "worker worktree must not base on another task's PR branch"
    );
    assert!(
        worker_wt.prior_work.is_none(),
        "unrelated provenance PR must not inject prior work: {:?}",
        worker_wt.prior_work
    );

    // Path 2: `judge_and_close` -> `start_judge` (legacy push-dispatch review path).
    // Restore Conflict on PR #138 and drop `t_other` so `judge_and_close` dispatches reviews
    // for `t_no_pr` and `t_own_pr`.
    pr_map
        .lock()
        .unwrap()
        .get_mut(pr_other_url)
        .unwrap()
        .merge_state = crate::gh::MergeState::Conflict;
    let other_detail = admin_client.task(&t_other).await.unwrap();
    admin_client
        .update_task(
            &t_other,
            &UpdateTask {
                agent: Some(dispatch_id.clone().into()),
                version: other_detail.task.version,
                status: Some(TaskStatus::Dropped),
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: None,
                auto: None,
                not_before: None,
                rank: None,
                owner: None,
                reason: None,
                repo: None,
                weight: None,
                resource_units: None,
                requires: None,
                tolerations: None,
                conflict_keys: None,
                affinity: None,
                preferred_runner: None,
                size: None,
                cooled: None,
                before: None,
                after: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
                parent: None,
            },
        )
        .await
        .unwrap();

    daemon
        .judge_and_close(&board, &dispatch_id, judges::Judging::All, 0, t_after_wait)
        .await
        .unwrap();

    let spawns = fake_runner.spawns();
    assert_eq!(
        spawns.len(),
        2,
        "expected review judges spawned for both t_no_pr and t_own_pr, got {spawns:?}"
    );
    let spawn_no_pr = spawns
        .iter()
        .find(|s| s.spec.title.contains(t_no_pr.as_str()))
        .expect("spawn for t_no_pr");
    let spawn_own_pr = spawns
        .iter()
        .find(|s| s.spec.title.contains(t_own_pr.as_str()))
        .expect("spawn for t_own_pr");
    assert_eq!(
        spawn_no_pr.spec.worktree.as_ref().map(|w| w.base.as_str()),
        Some("origin/main"),
        "start_judge must not check out another task's PR branch for no-PR task"
    );
    assert_eq!(
        spawn_own_pr.spec.worktree.as_ref().map(|w| w.base.as_str()),
        Some(format!("origin/{own_branch}").as_str()),
        "start_judge must still check out task's own PR branch"
    );
    // Confirm `t_no_pr` was NOT bounced to `open` because of `t_other`'s conflicting PR.
    assert_eq!(
        admin_client.task(&t_no_pr).await.unwrap().task.status,
        TaskStatus::Review
    );

    server_handle.abort();
}

#[tokio::test]
async fn pull_dispatch_verifies_run_worktree_exists_before_spawning_worker_and_review() {
    use axum::{Json, Router, extract::Path as AxumPath, routing::patch};
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let origin = dir.path().join("origin.git");
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&origin).unwrap();
    std::fs::create_dir_all(&repo_dir).unwrap();
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_git(&origin, &["init", "--bare", "-b", "main"]);
    run_git(&repo_dir, &["init", "-b", "main"]);
    run_git(
        &repo_dir,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::write(repo_dir.join("README.md"), "# demo\n").unwrap();
    run_git(&repo_dir, &["add", "."]);
    run_git(&repo_dir, &["commit", "-m", "init"]);
    run_git(&repo_dir, &["push", "-u", "origin", "main"]);

    let now: Timestamp = "2026-12-31T14:30:00Z".parse().unwrap();
    let board_slug: BoardSlug = "demo".parse().unwrap();
    let dev: DeviceName = "worker-linux".parse().unwrap();
    let repo_key = "github.com/example/demo";
    let worker_task_id: TaskId = "demo-1".parse().unwrap();
    let review_task_id: TaskId = "demo-2".parse().unwrap();
    let worker_run_id: RunId = "run-worker-missing-wt".parse().unwrap();
    let review_run_id: RunId = "run-review-missing-wt".parse().unwrap();
    let review_retry_run_id: RunId = "run-review-retry-ok".parse().unwrap();

    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Demo",
        "goal": "Ship",
        "status": "active",
        "repos": [repo_key],
        "autopilot": true,
        "verdict_judges": true,
        "parallel_tasks": 2,
        "usage_stop_at": 95,
        "home_devices": [dev],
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
        "created_at": now.to_rfc3339(),
        "updated_at": now.to_rfc3339(),
    });
    let make_detail_json = |id: &TaskId, status: &str, ready: bool| {
        let notes = if status == "review" {
            vec![serde_json::json!({
                "id": 1,
                "task": id,
                "agent": "antigravity:worker-1",
                "kind": "note",
                "text": "pr: none",
                "at": (now - TimeDelta::minutes(5)).to_rfc3339(),
            })]
        } else {
            vec![]
        };
        serde_json::json!({
            "task": {
                "id": id,
                "board": board_slug,
                "parent": null,
                "title": format!("Task {id}"),
                "body": "body",
                "acceptance": "check",
                "status": status,
                "priority": "p2",
                "blocked_reason": null,
                "owner": null,
                "owner_stale": false,
                "blockers": [],
                "ready": ready,
                "auto": true,
                "repo": repo_key,
                "version": 1,
                "created_by": "antigravity:worker-1",
                "created_at": (now - TimeDelta::minutes(10)).to_rfc3339(),
                "updated_at": (now - TimeDelta::minutes(10)).to_rfc3339(),
            },
            "notes": notes,
            "evidence": [],
            "blocks": [],
            "children": [],
            "history": [],
        })
    };
    let worker_detail_json = make_detail_json(&worker_task_id, "open", true);
    let review_detail_json = make_detail_json(&review_task_id, "review", false);

    // Mock server deletes the created run worktree when `PATCH /v1/runs/{id}` sets
    // `state=starting` while `sabotage_worktree` is armed, simulating a worktree vanishing
    // between `WorktreeManager::create` and `runner.spawn`.
    let sabotage_worktree = Arc::new(AtomicBool::new(true));
    let patches: Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    let app = {
        let board_json = board_json.clone();
        let worker_detail_json = worker_detail_json.clone();
        let review_detail_json = review_detail_json.clone();
        let sabotage = Arc::clone(&sabotage_worktree);
        let patches = Arc::clone(&patches);
        let dev_name = dev.clone();
        let slug = board_slug.clone();
        let worker_id_str = worker_task_id.to_string();
        Router::new()
            .route(
                "/v1/boards/{slug}",
                axum::routing::get(move || {
                    let b = board_json.clone();
                    async move { Json(b) }
                }),
            )
            .route(
                "/v1/tasks/{id}",
                axum::routing::get(move |AxumPath(id): AxumPath<String>| {
                    let wd = worker_detail_json.clone();
                    let rd = review_detail_json.clone();
                    let wid = worker_id_str.clone();
                    async move { if id == wid { Json(wd) } else { Json(rd) } }
                }),
            )
            .route(
                "/v1/runs",
                axum::routing::get(|| async { Json(Vec::<board_proto::Run>::new()) }),
            )
            .route(
                "/v1/agents/register",
                axum::routing::post(move |Json(body): Json<serde_json::Value>| async move {
                    Json(serde_json::json!({
                        "id": body["id"],
                        "runtime": "antigravity",
                        "device": "worker-linux",
                        "role": "coordinator",
                        "state": "running",
                        "created_at": now.to_rfc3339(),
                        "updated_at": now.to_rfc3339(),
                    }))
                }),
            )
            .route(
                "/v1/tasks/{id}/notes",
                axum::routing::post(move |AxumPath(id): AxumPath<String>| async move {
                    Json(serde_json::json!({
                        "id": 99,
                        "task": id,
                        "agent": "dispatch:worker-linux",
                        "kind": "note",
                        "text": "ok",
                        "at": now.to_rfc3339(),
                    }))
                }),
            )
            .route(
                "/v1/runs/{id}",
                patch(
                    move |AxumPath(id): AxumPath<String>, Json(body): Json<serde_json::Value>| {
                        let sabotage = Arc::clone(&sabotage);
                        let patches = Arc::clone(&patches);
                        let dev_name = dev_name.clone();
                        let slug = slug.clone();
                        async move {
                            if body.get("state").and_then(|v| v.as_str()) == Some("starting")
                                && sabotage.load(Ordering::Acquire)
                                && let Some(cwd) = body.get("cwd").and_then(|v| v.as_str())
                            {
                                let _ = std::fs::remove_dir_all(cwd);
                            }
                            patches.lock().unwrap().push((id.clone(), body.clone()));
                            let state = match body.get("state").and_then(|v| v.as_str()) {
                                Some("starting") => "starting",
                                Some("running") => "running",
                                Some("failed") => "failed",
                                Some("cancelled") => "cancelled",
                                _ => "running",
                            };
                            Json(serde_json::json!({
                                "id": id,
                                "origin": "managed",
                                "kind": "review",
                                "board": slug,
                                "device": dev_name,
                                "runner": "acp",
                                "state": state,
                                "cost_units": 2,
                                "lease_expires_at": (now + TimeDelta::minutes(3)).to_rfc3339(),
                                "started_at": now.to_rfc3339(),
                                "created_at": now.to_rfc3339(),
                                "updated_at": now.to_rfc3339(),
                            }))
                        }
                    },
                ),
            )
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock_handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let home = Home::at(dir.path().join("home"));
    let mut cfg = Config::default();
    cfg.projects.insert(repo_key.into(), repo_dir.clone());
    let client = Client::new(&format!("http://{addr}"), "tok".into(), None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config: cfg,
        client,
        device: dev.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    struct NoPrGh;
    impl crate::gh::Gh for NoPrGh {
        fn view<'a>(
            &'a self,
            _: &'a Path,
            url: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<crate::gh::PullRequest>> {
            let url = url.to_owned();
            Box::pin(async move { anyhow::bail!("unexpected gh view {url}") })
        }
        fn update_branch<'a>(
            &'a self,
            _: &'a Path,
            _: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<crate::gh::Updated>> {
            Box::pin(async { Ok(crate::gh::Updated::Done) })
        }
        fn ready<'a>(
            &'a self,
            _: &'a Path,
            _: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn merge<'a>(
            &'a self,
            _: &'a Path,
            _: &'a str,
            _: &str,
        ) -> futures_util::future::BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
            Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
        }
    }

    let fake_acp = crate::runner::FakeRunner::new("acp");
    let mut daemon = Daemon::new_headless(ctx)
        .with_runner(fake_acp.clone())
        .with_gh(NoPrGh);

    let make_claimed = |run_id: &RunId, kind: RunKind, task_id: &TaskId| ClaimedRun {
        run: board_proto::Run {
            id: run_id.clone(),
            origin: board_proto::RunOrigin::Managed,
            kind,
            board: Some(board_slug.clone()),
            task_id: Some(task_id.clone()),
            agent_id: None,
            device: dev.clone(),
            runner: "acp".into(),
            state: RunState::Leased,
            title: Some(format!("{} {task_id}", run_kind_str(kind))),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            cost_units: 2,
            lease_expires_at: Some(now + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            outcome: None,
            reason: None,
            policy_version: None,
            transcript_uri: None,
            transcript_sha256: None,
            created_at: now,
            updated_at: now,
            conflict_locks: vec![],
        },
        board: board_slug.clone(),
        task_id: Some(task_id.clone()),
        tasks: vec![task_id.clone()],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        repo: Some(repo_key.into()),
        conflict_keys: vec![],
        housekeeping_action: None,
    };

    let mut deferred = BTreeMap::new();
    // 1. Review run whose worktree vanishes before launch: fails cleanly, NEVER spawns ACP.
    daemon
        .execute_claimed_run(
            make_claimed(&review_run_id, RunKind::Review, &review_task_id),
            now,
            &mut deferred,
        )
        .await;
    assert!(
        fake_acp.spawns().is_empty(),
        "review runner must NEVER be spawned when run worktree disappeared before launch"
    );
    assert!(
        daemon.worktrees.records().unwrap().is_empty(),
        "dangling review worktree record must be cleaned up"
    );
    assert_eq!(
        daemon
            .db
            .get_local_run(review_run_id.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Failed
    );

    // 2. Worker run whose worktree vanishes before launch: fails cleanly, NEVER spawns ACP.
    daemon
        .execute_claimed_run(
            make_claimed(&worker_run_id, RunKind::Worker, &worker_task_id),
            now,
            &mut deferred,
        )
        .await;
    assert!(
        fake_acp.spawns().is_empty(),
        "worker runner must NEVER be spawned when run worktree disappeared before launch"
    );
    assert!(
        daemon.worktrees.records().unwrap().is_empty(),
        "dangling worker worktree record must be cleaned up"
    );
    assert_eq!(
        daemon
            .db
            .get_local_run(worker_run_id.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Failed
    );

    // Both runs transitioned to Failed on the server with the missing-worktree reason.
    {
        let recorded = patches.lock().unwrap();
        for rid in [review_run_id.as_str(), worker_run_id.as_str()] {
            let failed_patch = recorded.iter().find(|(id, body)| {
                id == rid && body.get("state").and_then(|v| v.as_str()) == Some("failed")
            });
            let (_, body) = failed_patch
                .unwrap_or_else(|| panic!("expected Failed patch for {rid}, got {recorded:?}"));
            let reason = body["reason"].as_str().unwrap_or("");
            assert!(
                reason.contains("does not exist") && reason.contains("pre_spawn"),
                "unexpected failure reason for {rid}: {reason}"
            );
        }
    }

    // Trail Rule: missing_worktree_before_spawn recorded for both runs.
    let drops = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap();
    let missing_drops: Vec<serde_json::Value> = drops
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .filter(|v: &serde_json::Value| v["kind"] == "missing_worktree_before_spawn")
        .collect();
    assert_eq!(
        missing_drops.len(),
        2,
        "expected Trail Rule drop for both review and worker runs: {drops}"
    );

    // 3. Clean retry after backoff expires when the worktree stays intact launches normally.
    sabotage_worktree.store(false, Ordering::Release);
    let retry_now = now + TimeDelta::minutes(10);
    daemon
        .execute_claimed_run(
            make_claimed(&review_retry_run_id, RunKind::Review, &review_task_id),
            retry_now,
            &mut deferred,
        )
        .await;
    let spawns = fake_acp.spawns();
    assert_eq!(
        spawns.len(),
        1,
        "retry run with intact worktree must launch cleanly"
    );
    assert!(
        spawns[0].workdir.is_dir() && spawns[0].workdir.join(".git").exists(),
        "launched review worktree must exist with .git metadata: {}",
        spawns[0].workdir.display()
    );

    // 4. Legacy `start_worker` fails cleanly if the non-git project dir disappears before spawn,
    //    rolling back `state.workers` and `local_runs` without invoking `runner.spawn`.
    let gone_dir = dir.path().join("gone-non-git-project");
    std::fs::create_dir_all(&gone_dir).unwrap();
    let mut legacy_cfg = Config::default();
    legacy_cfg
        .projects
        .insert(repo_key.into(), gone_dir.clone());
    let legacy_home = Home::at(dir.path().join("legacy-home"));
    let legacy_client = Client::new(&format!("http://{addr}"), "tok".into(), None, None).unwrap();
    let legacy_ctx = Ctx {
        home: legacy_home.clone(),
        config: legacy_cfg,
        client: legacy_client,
        device: dev.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let legacy_runner = crate::runner::FakeRunner::new("acp");
    let legacy_daemon = Daemon::new_headless(legacy_ctx)
        .with_runner(legacy_runner.clone())
        .with_gh(NoPrGh);
    std::fs::remove_dir_all(&gone_dir).unwrap();
    let verify_err = legacy_daemon
        .verify_run_workdir_before_spawn(
            &board_slug,
            Some(&worker_task_id),
            None,
            "worker",
            "acp",
            &gone_dir,
            None,
            None,
            "pre_spawn",
            now,
        )
        .unwrap_err();
    assert!(
        verify_err.to_string().contains("does not exist"),
        "{verify_err:#}"
    );
    assert!(legacy_runner.spawns().is_empty());
    let legacy_drops =
        std::fs::read_to_string(legacy_home.state_dir().join("daemon-drops.jsonl")).unwrap();
    assert!(
        legacy_drops.contains("\"kind\":\"missing_worktree_before_spawn\""),
        "{legacy_drops}"
    );

    mock_handle.abort();
}

#[tokio::test]
async fn prepare_claimed_review_worktree_logs_warning_on_default_base_fallback() {
    use reachability::test_capture::LogCapture;
    use std::collections::HashMap;
    use tracing::Level;
    use tracing::instrument::WithSubscriber as _;

    struct FakeFallbackGh {
        responses: HashMap<String, std::result::Result<crate::gh::PullRequest, String>>,
    }

    impl crate::gh::Gh for FakeFallbackGh {
        fn view<'a>(
            &'a self,
            _project: &'a Path,
            url: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::PullRequest>> {
            let resp = self.responses.get(url).cloned();
            let url = url.to_owned();
            Box::pin(async move {
                match resp {
                    Some(Ok(pr)) => Ok(pr),
                    Some(Err(msg)) => anyhow::bail!("{msg}"),
                    None => anyhow::bail!("unexpected PR lookup {url}"),
                }
            })
        }

        fn ready<'a>(&'a self, _project: &'a Path, _pr: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn update_branch<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
            Box::pin(async { Ok(crate::gh::Updated::Done) })
        }

        fn merge<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
            _head: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
            Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
        }
    }

    let dir = tempfile::TempDir::new().unwrap();
    let origin = dir.path().join("origin.git");
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&origin).unwrap();
    std::fs::create_dir_all(&repo_dir).unwrap();
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_git(&origin, &["init", "--bare", "-b", "main"]);
    run_git(&repo_dir, &["init", "-b", "main"]);
    run_git(
        &repo_dir,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::write(repo_dir.join("README.md"), "# demo\n").unwrap();
    run_git(&repo_dir, &["add", "."]);
    run_git(&repo_dir, &["commit", "-m", "init"]);
    run_git(&repo_dir, &["push", "-u", "origin", "main"]);

    let repo_key = "github.com/example/demo";
    let pr_read_err = "https://github.com/example/demo/pull/101";
    let pr_fork = "https://github.com/example/demo/pull/102";
    let pr_no_head = "https://github.com/example/demo/pull/103";
    let pr_merged_no_base = "https://github.com/example/demo/pull/104";
    let pr_missing_ref = "https://github.com/example/demo/pull/105";

    let base_pr = |url: &str| crate::gh::PullRequest {
        url: url.to_owned(),
        state: PrState::Open,
        draft: true,
        base_ref: "main".to_owned(),
        head_ref: "task/demo-1".to_owned(),
        head_oid: "1111111111111111111111111111111111111111".to_owned(),
        cross_repository: false,
        merge_commit: None,
        merge_state: crate::gh::MergeState::Clean,
        draft_mergeable: false,
        review_decision: crate::gh::ReviewDecision::None,
        checks: crate::gh::Checks::Passed,
        passed_checks: Vec::new(),
        billing_refused_checks: Vec::new(),
    };

    let mut responses = HashMap::new();
    responses.insert(pr_read_err.to_owned(), Err("gh api 502".to_owned()));
    responses.insert(
        pr_fork.to_owned(),
        Ok(crate::gh::PullRequest {
            head_ref: "task/demo-2".to_owned(),
            cross_repository: true,
            ..base_pr(pr_fork)
        }),
    );
    responses.insert(
        pr_no_head.to_owned(),
        Ok(crate::gh::PullRequest {
            head_ref: String::new(),
            ..base_pr(pr_no_head)
        }),
    );
    responses.insert(
        pr_merged_no_base.to_owned(),
        Ok(crate::gh::PullRequest {
            state: PrState::Merged,
            base_ref: String::new(),
            head_ref: "task/demo-4".to_owned(),
            ..base_pr(pr_merged_no_base)
        }),
    );
    responses.insert(
        pr_missing_ref.to_owned(),
        Ok(crate::gh::PullRequest {
            head_ref: "task/demo-5".to_owned(),
            ..base_pr(pr_missing_ref)
        }),
    );

    let now: Timestamp = "2026-12-31T12:00:00Z".parse().unwrap();
    let after_wait = now + judges::REVIEW_PR_WAIT + TimeDelta::seconds(5);
    let board_slug: BoardSlug = "demo".parse().unwrap();
    let board = Board {
        slug: board_slug.clone(),
        title: "Demo".to_owned(),
        goal: String::new(),
        status: BoardStatus::Active,
        autopilot: true,
        temporary: false,
        repos: vec![repo_key.to_owned()],
        home_devices: vec!["test-mac".parse().unwrap()],
        coordinator: None,
        parallel_tasks: 1,
        parallel_tasks_until: None,
        parallel_tasks_prev: None,
        usage_stop_at: 90,
        usage_stop_at_until: None,
        usage_stop_at_prev: None,
        reserve_exempt: false,
        verdict_judges: true,
        goal_review_every_secs: None,
        kind: board_proto::BoardKind::Project,
        curate_every_secs: None,
        deploy_mode: board_proto::DeployMode::Auto,
        requires: Vec::new(),
        dispatch: board_proto::Dispatch::Daemon,
        counts: board_proto::StatusCounts::default(),
        open_asks: 0,
        paused_at: None,
        created_at: now,
        updated_at: now,
    };

    let mut daemon_cfg = Config::default();
    daemon_cfg
        .projects
        .insert(repo_key.into(), repo_dir.clone());
    let ctx = Ctx {
        home: Home::at(dir.path().join("home")),
        config: daemon_cfg,
        client: Client::new("http://127.0.0.1:9", "tok".into(), None, None).unwrap(),
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let daemon = Daemon::new_headless(ctx).with_gh(FakeFallbackGh { responses });

    let make_detail = |id: &str, notes: Vec<(&str, String)>| {
        let tid: TaskId = id.parse().unwrap();
        let task: Task = serde_json::from_value(serde_json::json!({
            "id": tid,
            "board": board_slug,
            "title": format!("Task {id}"),
            "body": "Body",
            "acceptance": "Tests pass",
            "status": "review",
            "priority": "p3",
            "size": "xs",
            "auto": true,
            "proposal": false,
            "created_by": "t3:user",
            "owner_stale": false,
            "blockers": [],
            "blockers_closed": true,
            "ready": false,
            "version": 1,
            "created_at": now.to_rfc3339(),
            "updated_at": now.to_rfc3339(),
        }))
        .unwrap();
        let notes = notes
            .into_iter()
            .enumerate()
            .map(|(i, (agent, text))| board_proto::Note {
                id: (i + 1) as i64,
                task: tid.clone(),
                agent: agent.parse().unwrap(),
                kind: NoteKind::Note,
                text,
                at: now,
            })
            .collect();
        board_proto::TaskDetail {
            task,
            children: Vec::new(),
            child_tasks: Vec::new(),
            blocks: Vec::new(),
            notes,
            asks: Vec::new(),
            evidence: Vec::new(),
            history: Vec::new(),
            handles: BTreeMap::new(),
        }
    };

    let cases = [
        (
            "demo-1",
            vec![("antigravity:worker", format!("pr: {pr_read_err}"))],
            now,
            format!("reading {pr_read_err}: gh api 502"),
        ),
        (
            "demo-2",
            vec![("antigravity:worker", format!("pr: {pr_fork}"))],
            now,
            format!("pull request {pr_fork} is from a fork and not on origin"),
        ),
        (
            "demo-3",
            vec![("antigravity:worker", format!("pr: {pr_no_head}"))],
            now,
            format!("pull request {pr_no_head} has no head branch"),
        ),
        (
            "demo-4",
            vec![("antigravity:worker", format!("pr: {pr_merged_no_base}"))],
            now,
            format!("merged pull request {pr_merged_no_base} has no base branch"),
        ),
        (
            "demo-5",
            vec![("antigravity:worker", format!("pr: {pr_missing_ref}"))],
            now,
            "fetching task/demo-5".to_owned(),
        ),
        (
            "demo-6",
            vec![("antigravity:worker", "pr: none".to_owned())],
            now,
            "task notes declare pr: none".to_owned(),
        ),
        (
            "demo-7",
            vec![("dispatch:test-mac", format!("{WORKER_NOTE_IN_PLACE}run-1"))],
            after_wait,
            "no PR or worker branch resolved".to_owned(),
        ),
        (
            "demo-8",
            vec![],
            after_wait,
            "fetching task/demo-8".to_owned(),
        ),
    ];

    for (task_id, notes, ts, expected_reason) in cases {
        let detail = make_detail(task_id, notes);
        let (capture, subscriber) = LogCapture::new();
        let prep = daemon
            .prepare_claimed_review_worktree(&board, &detail, Some(repo_key), &repo_dir, ts)
            .with_subscriber(subscriber)
            .await
            .unwrap();
        match prep {
            ReviewPrep::Ready(Some(wt), Some(note), _) => {
                assert_eq!(wt.base, "origin/main", "case {task_id}");
                assert!(note.contains("origin/main"), "case {task_id}: {note}");
            }
            other => panic!("case {task_id}: expected Ready on DefaultBase, got {other:?}"),
        }
        let warns = capture.messages_at(Level::WARN);
        assert!(
            warns.iter().any(|msg| {
                msg.contains(&format!("review of {task_id}:"))
                    && msg.contains(&expected_reason)
                    && msg.contains("starting from origin/main")
            }),
            "case {task_id}: expected WARN naming task, `{expected_reason}`, and `origin/main`, got {warns:?}"
        );
    }

    // While still within `REVIEW_PR_WAIT`, `prepare_claimed_review_worktree` defers with
    // `WaitForPr` and must not emit the DefaultBase fallback warning yet.
    let wait_detail = make_detail(
        "demo-9",
        vec![("dispatch:test-mac", format!("{WORKER_NOTE_IN_PLACE}run-2"))],
    );
    let (wait_capture, wait_sub) = LogCapture::new();
    let wait_prep = daemon
        .prepare_claimed_review_worktree(&board, &wait_detail, Some(repo_key), &repo_dir, now)
        .with_subscriber(wait_sub)
        .await
        .unwrap();
    assert!(
        matches!(wait_prep, ReviewPrep::WaitForPr(_)),
        "expected WaitForPr within REVIEW_PR_WAIT, got {wait_prep:?}"
    );
    assert!(
        wait_capture.messages_at(Level::WARN).is_empty(),
        "unexpected WARN during WaitForPr: {:?}",
        wait_capture.messages_at(Level::WARN)
    );
}
