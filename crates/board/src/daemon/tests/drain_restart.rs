use super::*;

#[test]
fn should_self_restart_requires_known_differing_commits() {
    assert!(!should_self_restart("unknown", Some("abcdef012345")));
    assert!(!should_self_restart("", Some("abcdef012345")));
    assert!(!should_self_restart("abcdef012345", None));
    assert!(!should_self_restart("abcdef012345", Some("unknown")));
    assert!(!should_self_restart("abcdef012345", Some("")));
    assert!(!should_self_restart("abcdef012345", Some("abcdef012345")));
    assert!(should_self_restart("111111111111", Some("222222222222")));
}

#[cfg(unix)]
#[test]
fn macos_self_restart_script_reloads_plist_with_bootout_and_bootstrap_and_falls_back_to_kickstart()
{
    let dir = tempfile::tempdir().unwrap();
    let bin_dir = dir.path().join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let log_path = dir.path().join("launchctl.log");
    let loaded_path = dir.path().join("loaded");
    let stub = bin_dir.join("launchctl");
    crate::test_script::write_script(
        &stub,
        &format!(
            "#!/bin/sh\n\
             echo \"$*\" >> '{}'\n\
             case \"$1\" in\n\
             print) [ -f '{}' ] || exit 113 ;;\n\
             bootout) rm -f '{}' ;;\n\
             bootstrap) : > '{}' ;;\n\
             esac\n",
            log_path.display(),
            loaded_path.display(),
            loaded_path.display(),
            loaded_path.display(),
        ),
    );

    let path_env = format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );

    // 1. When the LaunchAgent plist exists, reload via bootout + bootstrap (no kickstart).
    let plist = dir.path().join("dev.agent-board.watch.plist");
    std::fs::write(&plist, "<plist/>").unwrap();
    std::fs::write(&loaded_path, "").unwrap();
    let script = macos_self_restart_script(501, "dev.agent-board.watch", Some(&plist));
    assert!(
        script.contains("trap '' TERM HUP"),
        "macos self-restart script must trap TERM and HUP"
    );
    let fast_script = script.replacen("sleep 1; ", "", 1);
    let out = std::process::Command::new("/bin/sh")
        .arg("-c")
        .arg(&fast_script)
        .env("PATH", &path_env)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "script failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let log = std::fs::read_to_string(&log_path).unwrap();
    assert!(
        log.contains("bootout gui/501/dev.agent-board.watch"),
        "{log}"
    );
    assert!(
        log.contains(&format!("bootstrap gui/501 {}", plist.display())),
        "{log}"
    );
    assert!(!log.contains("kickstart"), "{log}");

    // 2. When no plist exists, fall back to kickstart -k.
    std::fs::remove_file(&plist).unwrap();
    std::fs::remove_file(&loaded_path).unwrap();
    std::fs::write(&log_path, "").unwrap();
    let out2 = std::process::Command::new("/bin/sh")
        .arg("-c")
        .arg(&fast_script)
        .env("PATH", &path_env)
        .output()
        .unwrap();
    assert!(
        out2.status.success(),
        "fallback script failed: {}",
        String::from_utf8_lossy(&out2.stderr)
    );
    let log2 = std::fs::read_to_string(&log_path).unwrap();
    assert!(
        log2.contains("kickstart -k gui/501/dev.agent-board.watch"),
        "{log2}"
    );
}

#[tokio::test]
async fn after_merge_deploy_finishes_task_and_run_before_triggering_self_restart() {
    use std::sync::Mutex;

    use board_proto::{CreateBoard, CreateRun, CreateTask, Priority, RegisterAgent, RunOrigin};
    use board_server::{AppState, Db, ManualClock, ServerConfig};

    struct FakeGh;

    impl Gh for FakeGh {
        fn view<'a>(
            &'a self,
            _project: &'a Path,
            url: &'a str,
        ) -> BoxFuture<'a, Result<crate::gh::PullRequest>> {
            let url = url.to_owned();
            Box::pin(async move {
                Ok(crate::gh::PullRequest {
                    url,
                    state: PrState::Merged,
                    draft: false,
                    base_ref: "main".to_owned(),
                    head_ref: "task/deploy".to_owned(),
                    head_oid: "1111111111111111111111111111111111111111".to_owned(),
                    cross_repository: false,
                    merge_commit: Some("2222222222222222222222222222222222222222".to_owned()),
                    merge_state: crate::gh::MergeState::Clean,
                    draft_mergeable: false,
                    review_decision: crate::gh::ReviewDecision::Approved,
                    checks: crate::gh::Checks::Passed,
                    passed_checks: vec!["rust".to_owned()],
                    billing_refused_checks: Vec::new(),
                })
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

    struct FakeDeployer {
        events: Arc<Mutex<Vec<String>>>,
        installed: Arc<Mutex<Option<String>>>,
        next_installed: Option<String>,
    }

    impl UpgradeDeployer for FakeDeployer {
        fn run_upgrade<'a>(
            &'a self,
            _project: &'a Path,
            sha: &'a str,
        ) -> BoxFuture<'a, Result<UpgradeRunOutput>> {
            self.events.lock().unwrap().push(format!("upgrade:{sha}"));
            if let Some(ref commit) = self.next_installed {
                *self.installed.lock().unwrap() = Some(commit.clone());
            }
            Box::pin(async {
                Ok(UpgradeRunOutput {
                    exit_code: 0,
                    output_tail: "done: local restart deferred".to_owned(),
                })
            })
        }
    }

    struct FakeRestarter {
        running: String,
        installed: Arc<Mutex<Option<String>>>,
        events: Arc<Mutex<Vec<String>>>,
        server_db_path: PathBuf,
        expected_task: TaskId,
        expected_run_id: Arc<Mutex<Option<RunId>>>,
        local_db: LocalDb,
    }

    impl SelfRestarter for FakeRestarter {
        fn running_commit(&self) -> &str {
            &self.running
        }

        fn installed_commit(&self) -> BoxFuture<'_, Option<String>> {
            let commit = self.installed.lock().unwrap().clone();
            Box::pin(async move { commit })
        }

        fn trigger_restart(&self, running: &str, installed: &str) -> Result<()> {
            // Verify ordering invariant: at the moment self-restart triggers, the task MUST
            // already be Done on the server, the server Run MUST already be Succeeded, and
            // local daemon.db MUST already record the run as Finished.
            let conn = rusqlite::Connection::open(&self.server_db_path).unwrap();
            let task_status: String = conn
                .query_row(
                    "SELECT status FROM tasks WHERE id = ?1",
                    [self.expected_task.as_str()],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                task_status, "done",
                "task must be marked done BEFORE self-restart triggers"
            );
            let run_id = self
                .expected_run_id
                .lock()
                .unwrap()
                .clone()
                .expect("expected run id");
            let run_state: String = conn
                .query_row(
                    "SELECT state FROM runs WHERE id = ?1",
                    [run_id.as_str()],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                run_state, "succeeded",
                "after-merge-deploy run must be Succeeded on server BEFORE self-restart triggers"
            );
            let local_rec = self
                .local_db
                .get_local_run(run_id.as_str())
                .unwrap()
                .expect("local run record");
            assert_eq!(
                local_rec.state,
                LocalRunState::Finished,
                "local daemon.db run must be Finished BEFORE self-restart triggers"
            );
            self.events
                .lock()
                .unwrap()
                .push(format!("restart:{running}->{installed}"));
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let t0: Timestamp = "2026-11-27T00:00:00Z".parse().unwrap();
    let clock = Arc::new(ManualClock::new(t0));
    let state = AppState::new(db, &ServerConfig::new(db_path.clone()), clock);
    let dev: DeviceName = "mac-air".parse().unwrap();
    let token = state.create_device(&dev, true).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_state = state.clone();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(srv_state)).await;
    });

    let base_url = format!("http://{addr}");
    let client_as =
        |agent: Option<AgentId>| Client::new(&base_url, token.clone(), agent, None).unwrap();
    let worker_id: AgentId = "t3:worker-1".parse().unwrap();
    let review_id: AgentId = "antigravity:rev-1".parse().unwrap();
    let dispatch_id: AgentId = "dispatch:mac-air".parse().unwrap();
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
            runtime: Runtime::Antigravity,
            device: dev.clone(),
            role,
            title: None,
            repo: Some("github.com/o/r".into()),
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    }
    let _board = admin_client
        .create_board(&CreateBoard {
            slug: "factory".parse().unwrap(),
            title: "Factory".into(),
            goal: "Ship".into(),
            autopilot: true,
            temporary: false,
            repos: vec!["github.com/o/r".into()],
            home_devices: vec![dev.clone()],
        })
        .await
        .unwrap();

    let sha = "2222222222222222222222222222222222222222";
    let setup_deploy_task = |title: &str| {
        let admin_client = admin_client.clone();
        let worker_client = worker_client.clone();
        let review_client = review_client.clone();
        let worker_id = worker_id.clone();
        let review_id = review_id.clone();
        let dispatch_id = dispatch_id.clone();
        let dev = dev.clone();
        let title = title.to_owned();
        async move {
            let created = worker_client
                .create_task(&CreateTask {
                    board: "factory".parse().unwrap(),
                    title,
                    body: "Deploy".into(),
                    acceptance: "deploy/upgrade.sh --yes".into(),
                    priority: Priority::P1,
                    parent: None,
                    blockers: vec![],
                    auto: Some(true),
                    not_before: None,
                    rank: None,
                    rank_top: false,
                    claim: true,
                    agent: worker_id.clone(),
                    repo: Some("github.com/o/r".into()),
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
            let rev_run = admin_client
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
            let pass_note = review_client
                .add_note(
                    &created.id,
                    &AddNote {
                        agent: review_id.clone(),
                        kind: NoteKind::Decision,
                        text: "review: pass. Clean diff.\npr: https://github.com/o/r/pull/99\nafter merge: deploy/upgrade.sh --yes".into(),
                    },
                )
                .await
                .unwrap();
            admin_client
                .update_run(
                    &rev_run.id,
                    &UpdateRun {
                        state: Some(RunState::Succeeded),
                        outcome: Some(Some(serde_json::json!({"status": "review_pass"}))),
                        ..UpdateRun::default()
                    },
                )
                .await
                .unwrap();
            let ready_text = format!(
                "{} review pass #{}. pr: https://github.com/o/r/pull/99; merge_commit: {sha}.\n\
                 after merge: deploy/upgrade.sh --yes",
                judges::AFTER_MERGE_READY_NOTE,
                pass_note.id
            );
            admin_client
                .add_note(
                    &created.id,
                    &AddNote {
                        agent: dispatch_id.clone(),
                        kind: NoteKind::Note,
                        text: ready_text,
                    },
                )
                .await
                .unwrap();
            created.id
        }
    };

    let proj_dir = dir.path().join("repo");
    std::fs::create_dir_all(&proj_dir).unwrap();

    // Scenario 1: Binary changes ("111111111111" -> "222222222222") ->
    // upgrade runs, task closes, run succeeds, daemon.db updates, and ONLY THEN self-restart fires.
    let task_1 = setup_deploy_task("Upgrade binary").await;
    let home_1 = Home::at(dir.path().join("home-1"));
    let mut cfg_1 = Config {
        server: Some(base_url.clone()),
        device: Some(dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg_1
        .projects
        .insert("github.com/o/r".into(), proj_dir.clone());
    let ctx_1 = Ctx {
        home: home_1,
        config: cfg_1,
        client: client_as(None),
        device: dev.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let events_1 = Arc::new(Mutex::new(Vec::<String>::new()));
    let installed_1 = Arc::new(Mutex::new(Some("111111111111".to_owned())));
    let expected_run_1 = Arc::new(Mutex::new(None::<RunId>));
    let mut daemon_1 = Daemon::new(ctx_1, T3Cli::locate(None))
        .with_runner(crate::runner::FakeRunner::new("acp"))
        .with_upgrade_conf(true)
        .with_gh(FakeGh)
        .with_upgrade_deployer(FakeDeployer {
            events: Arc::clone(&events_1),
            installed: Arc::clone(&installed_1),
            next_installed: Some("222222222222".to_owned()),
        });
    let local_db_1 = daemon_1.db().clone();
    daemon_1 = daemon_1.with_self_restarter(FakeRestarter {
        running: "111111111111".to_owned(),
        installed: Arc::clone(&installed_1),
        events: Arc::clone(&events_1),
        server_db_path: db_path.clone(),
        expected_task: task_1.clone(),
        expected_run_id: Arc::clone(&expected_run_1),
        local_db: local_db_1,
    });

    daemon_1.send_heartbeat(t0).await.unwrap();
    daemon_1.reconcile(t0).await.unwrap();
    assert_eq!(
        daemon_1.bg_merges.len(),
        1,
        "after-merge-deploy must spawn into bg_merges"
    );
    let run_id_1 = daemon_1.bg_merges.keys().next().unwrap().clone();
    *expected_run_1.lock().unwrap() = Some(run_id_1.clone());
    // reconcile_pull calls sync_resource_ledger right after spawning bg_merges;
    // verify run:{run_id} stays in resource_ledger while the deploy is tracked.
    let ledger_during_bg = daemon_1.db().list_resources().unwrap();
    assert!(
        ledger_during_bg.iter().any(|e| {
            e.entry_id == format!("run:{run_id_1}")
                && e.origin == ResourceOrigin::Managed
                && e.run_id.as_deref() == Some(run_id_1.as_str())
                && e.cost_units == 1
        }),
        "sync_resource_ledger must preserve active bg_merges entry: {ledger_during_bg:?}"
    );

    // Wait for the background deploy task to finish `upgrade.sh` + `task_done` + `update_run`.
    for _ in 0..100 {
        if daemon_1
            .bg_merges
            .values()
            .all(|bg| bg.handle.is_finished())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        daemon_1
            .bg_merges
            .values()
            .all(|bg| bg.handle.is_finished()),
        "bg deploy task did not complete in time"
    );
    // Before `renew_runs` reaps it, self-restart has not triggered yet.
    assert_eq!(*events_1.lock().unwrap(), vec![format!("upgrade:{sha}")]);

    // Reaping updates daemon.db and triggers self-restart (whose assertions prove server
    // task=Done, server run=Succeeded, and daemon.db=Finished all completed first).
    daemon_1
        .renew_runs(t0 + TimeDelta::seconds(5))
        .await
        .unwrap();
    assert!(
        daemon_1
            .db()
            .list_resources()
            .unwrap()
            .iter()
            .all(|e| e.entry_id != format!("run:{run_id_1}")),
        "renew_runs must remove reaped bg_merges entry from resource_ledger"
    );
    assert_eq!(
        *events_1.lock().unwrap(),
        vec![
            format!("upgrade:{sha}"),
            "restart:111111111111->222222222222".to_owned(),
        ]
    );
    assert!(daemon_1.self_restart_triggered_at.is_some());

    // Scenario 2: Binary unchanged ("222222222222" == "222222222222") ->
    // task closes and run succeeds cleanly, and NO self-restart is triggered.
    let task_2 = setup_deploy_task("No-op binary deploy").await;
    let home_2 = Home::at(dir.path().join("home-2"));
    let mut cfg_2 = Config {
        server: Some(base_url.clone()),
        device: Some(dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg_2.projects.insert("github.com/o/r".into(), proj_dir);
    let ctx_2 = Ctx {
        home: home_2,
        config: cfg_2,
        client: client_as(None),
        device: dev,
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let events_2 = Arc::new(Mutex::new(Vec::<String>::new()));
    let installed_2 = Arc::new(Mutex::new(Some("222222222222".to_owned())));
    let expected_run_2 = Arc::new(Mutex::new(None::<RunId>));
    let mut daemon_2 = Daemon::new(ctx_2, T3Cli::locate(None))
        .with_runner(crate::runner::FakeRunner::new("acp"))
        .with_upgrade_conf(true)
        .with_gh(FakeGh)
        .with_upgrade_deployer(FakeDeployer {
            events: Arc::clone(&events_2),
            installed: Arc::clone(&installed_2),
            next_installed: None,
        });
    let local_db_2 = daemon_2.db().clone();
    daemon_2 = daemon_2.with_self_restarter(FakeRestarter {
        running: "222222222222".to_owned(),
        installed: Arc::clone(&installed_2),
        events: Arc::clone(&events_2),
        server_db_path: db_path,
        expected_task: task_2.clone(),
        expected_run_id: Arc::clone(&expected_run_2),
        local_db: local_db_2,
    });

    let t2 = t0 + TimeDelta::seconds(30);
    daemon_2.send_heartbeat(t2).await.unwrap();
    daemon_2.reconcile(t2).await.unwrap();
    assert_eq!(daemon_2.bg_merges.len(), 1);
    let run_id_2 = daemon_2.bg_merges.keys().next().unwrap().clone();
    *expected_run_2.lock().unwrap() = Some(run_id_2.clone());
    for _ in 0..100 {
        if daemon_2
            .bg_merges
            .values()
            .all(|bg| bg.handle.is_finished())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    daemon_2
        .renew_runs(t2 + TimeDelta::seconds(5))
        .await
        .unwrap();
    assert_eq!(
        admin_client.task(&task_2).await.unwrap().task.status,
        TaskStatus::Done
    );
    assert_eq!(
        admin_client.get_run(&run_id_2).await.unwrap().state,
        RunState::Succeeded
    );
    assert_eq!(
        *events_2.lock().unwrap(),
        vec![format!("upgrade:{sha}")],
        "unchanged binary must NOT trigger self-restart"
    );
    assert!(daemon_2.self_restart_triggered_at.is_none());

    state.shutdown();
    server_handle.abort();
}

#[tokio::test]
async fn self_restart_drains_active_acp_runs_and_records_trail_on_drain_and_timeout() {
    use std::sync::Mutex;

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let dev: DeviceName = "test-mac".parse().unwrap();
    let config = Config {
        server: Some("http://127.0.0.1:1".into()),
        device: Some(dev.clone()),
        ..Config::default()
    };
    let ctx = Ctx {
        home: home.clone(),
        config,
        client: Client::new("http://127.0.0.1:1", "tok".into(), None, None).unwrap(),
        device: dev,
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };

    struct CountingRestarter {
        running: String,
        installed: String,
        triggers: Arc<Mutex<Vec<(String, String)>>>,
    }
    impl SelfRestarter for CountingRestarter {
        fn running_commit(&self) -> &str {
            &self.running
        }
        fn installed_commit(&self) -> BoxFuture<'_, Option<String>> {
            let installed = self.installed.clone();
            Box::pin(async move { Some(installed) })
        }
        fn trigger_restart(&self, running: &str, installed: &str) -> Result<()> {
            self.triggers
                .lock()
                .unwrap()
                .push((running.to_owned(), installed.to_owned()));
            Ok(())
        }
    }

    let triggers = Arc::new(Mutex::new(Vec::new()));
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None)).with_self_restarter(CountingRestarter {
        running: "111111111111".into(),
        installed: "222222222222".into(),
        triggers: Arc::clone(&triggers),
    });
    let t0 = chrono::Utc::now();

    // 1. Active ACP run holds self-restart in drain mode (blocking new claims) until done.
    let acp_run_id: RunId = "run-acp-drain-test".parse().unwrap();
    daemon.state.managed_runs.insert(
        acp_run_id.clone(),
        ManagedRun {
            run_id: acp_run_id.clone(),
            board: "agent-board".parse().unwrap(),
            task_id: None,
            tasks: vec![],
            kind: RunKind::Review,
            runner: "acp".into(),
            native_id: Some("sess-1".into()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "review test".into(),
            started_at: t0,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );
    daemon.self_restart_needed = true;
    daemon.maybe_trigger_self_restart(t0).await;
    assert!(
        daemon.self_restart_draining(t0 + TimeDelta::seconds(5)),
        "must enter pre-restart ACP drain mode while ACP run is active"
    );
    assert!(
        triggers.lock().unwrap().is_empty(),
        "must NOT trigger self-restart while ACP run is active"
    );
    let started_trail = std::fs::read_to_string(home.state_dir().join("self-restart-drains.jsonl"))
        .expect("Trail Rule started record must be written before entering drain");
    assert!(
        started_trail.contains("\"outcome\":\"started\"")
            && started_trail.contains("run-acp-drain-test"),
        "{started_trail}"
    );

    // Once the ACP run finishes, self-restart triggers immediately and writes a Trail record.
    daemon.state.managed_runs.remove(&acp_run_id);
    let t1 = t0 + TimeDelta::seconds(42);
    daemon.maybe_trigger_self_restart(t1).await;
    assert_eq!(
        *triggers.lock().unwrap(),
        vec![("111111111111".into(), "222222222222".into())]
    );
    let trail = std::fs::read_to_string(home.state_dir().join("self-restart-drains.jsonl"))
        .expect("Trail Rule drain record must exist");
    assert!(
        trail.contains("\"outcome\":\"drained\"") && trail.contains("\"waited_secs\":42"),
        "{trail}"
    );

    // 2. Bounded timeout: if an ACP run exceeds SELF_RESTART_ACP_DRAIN_SECS, logs timeout
    //    Trail Rule record naming remaining ACP run(s) and proceeds with restart.
    daemon.self_restart_triggered_at = None;
    triggers.lock().unwrap().clear();
    let stuck_run_id: RunId = "run-acp-stuck-test".parse().unwrap();
    daemon.state.managed_runs.insert(
        stuck_run_id.clone(),
        ManagedRun {
            run_id: stuck_run_id.clone(),
            board: "agent-board".parse().unwrap(),
            task_id: None,
            tasks: vec![],
            kind: RunKind::Review,
            runner: "acp".into(),
            native_id: Some("sess-2".into()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "review stuck".into(),
            started_at: t1,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );
    daemon.self_restart_needed = true;
    daemon.maybe_trigger_self_restart(t1).await;
    assert!(triggers.lock().unwrap().is_empty());
    let t2 = t1 + TimeDelta::seconds(SELF_RESTART_ACP_DRAIN_SECS);
    daemon.maybe_trigger_self_restart(t2).await;
    assert_eq!(triggers.lock().unwrap().len(), 1);
    let trail =
        std::fs::read_to_string(home.state_dir().join("self-restart-drains.jsonl")).unwrap();
    assert!(
        trail.contains("\"outcome\":\"timeout\"") && trail.contains("run-acp-stuck-test"),
        "{trail}"
    );
}

#[tokio::test]
async fn external_deploy_drain_blocks_new_claims_drains_acp_runs_and_records_trail() {
    use crate::relay::{DrainControl, DrainRequest};

    struct StubRestarter;
    impl SelfRestarter for StubRestarter {
        fn running_commit(&self) -> &str {
            "111111111111"
        }
        fn installed_commit(&self) -> BoxFuture<'_, Option<String>> {
            Box::pin(async { Some("222222222222".to_owned()) })
        }
        fn trigger_restart(&self, _running: &str, _installed: &str) -> Result<()> {
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let dev: DeviceName = "mac-air".parse().unwrap();
    let client = Client::new("http://127.0.0.1:9", "tok".into(), None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config: Config {
            server: Some("http://127.0.0.1:9".into()),
            device: Some(dev.clone()),
            ..Config::default()
        },
        device: dev,
        client,
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let drain = Arc::new(DrainControl::new());
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None))
        .with_self_restarter(StubRestarter)
        .with_drain_control(Arc::clone(&drain));

    let t0 = chrono::Utc::now();
    let acp_run_id: RunId = "run-acp-ext-1".parse().unwrap();
    daemon.state.managed_runs.insert(
        acp_run_id.clone(),
        ManagedRun {
            run_id: acp_run_id.clone(),
            board: "agent-board".parse().unwrap(),
            task_id: None,
            tasks: vec![],
            kind: RunKind::Review,
            runner: "acp".into(),
            native_id: Some("sess-ext-1".into()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "review ext".into(),
            started_at: t0,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );

    // 1. Request external drain while an ACP run is active: blocks new claims immediately,
    //    writes Trail Rule `"started"` record, and reports `ready_to_restart: false`.
    let (_epoch, _) = drain.request(
        DrainRequest {
            timeout_secs: Some(240),
            target_commit: Some("222222222222".into()),
            reason: Some("upgrade".into()),
        },
        t0,
        SELF_RESTART_DRAIN_SECS,
    );
    assert!(
        daemon.self_restart_draining(t0),
        "must block new pull claims immediately once external drain is requested"
    );
    daemon.check_external_drain(t0).await;
    let st = drain.status(t0);
    assert!(st.draining && st.acknowledged && !st.ready_to_restart && !st.drained);
    assert_eq!(st.active_acp_runs, vec!["run-acp-ext-1".to_owned()]);
    assert_eq!(st.active_acp_count, 1);
    assert_eq!(st.timeout_secs, 240);

    let trail =
        std::fs::read_to_string(home.state_dir().join("self-restart-drains.jsonl")).unwrap();
    assert!(
        trail.contains("\"trigger\":\"external_drain\"")
            && trail.contains("\"outcome\":\"started\"")
            && trail.contains("\"reason\":\"upgrade\"")
            && trail.contains("\"timeout_secs\":240")
            && trail.contains("run-acp-ext-1"),
        "{trail}"
    );

    // 2. Once the ACP run completes, drain transitions to `drained` + `ready_to_restart: true`,
    //    writes Trail Rule `"drained"` record, and holds claims briefly during restart grace.
    daemon.state.managed_runs.remove(&acp_run_id);
    let t1 = t0 + TimeDelta::seconds(37);
    daemon.check_external_drain(t1).await;
    let st = drain.status(t1);
    assert!(st.ready_to_restart && st.drained && !st.timed_out);
    assert_eq!(st.active_acp_count, 0);
    assert_eq!(st.waited_secs, 37);
    assert!(
        daemon.self_restart_draining(t1 + TimeDelta::seconds(5)),
        "must still hold new claims during post-drain restart grace window"
    );
    // After post-drain grace elapses without SIGTERM, normal dispatch resumes automatically.
    assert!(
        !daemon.self_restart_draining(t1 + TimeDelta::seconds(SELF_RESTART_DRAIN_SECS)),
        "must resume dispatch once post-drain grace expires without SIGTERM"
    );
    let trail =
        std::fs::read_to_string(home.state_dir().join("self-restart-drains.jsonl")).unwrap();
    assert!(
        trail.contains("\"outcome\":\"drained\"") && trail.contains("\"waited_secs\":37"),
        "{trail}"
    );

    // 3. Bounded timeout: an ACP run still active at `timeout_secs` writes `"timeout"` Trail
    //    Rule record naming the remaining run and marks `ready_to_restart: true`.
    let stuck_id: RunId = "run-acp-ext-stuck".parse().unwrap();
    daemon.state.managed_runs.insert(
        stuck_id.clone(),
        ManagedRun {
            run_id: stuck_id.clone(),
            board: "agent-board".parse().unwrap(),
            task_id: None,
            tasks: vec![],
            kind: RunKind::Review,
            runner: "acp".into(),
            native_id: Some("sess-ext-2".into()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "review stuck".into(),
            started_at: t1,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );
    let t2 = t1 + TimeDelta::seconds(SELF_RESTART_DRAIN_SECS + 1);
    drain.request(
        DrainRequest {
            timeout_secs: Some(300),
            target_commit: Some("333333333333".into()),
            reason: Some("upgrade".into()),
        },
        t2,
        SELF_RESTART_DRAIN_SECS,
    );
    daemon.check_external_drain(t2).await;
    assert!(!drain.status(t2).ready_to_restart);
    let t3 = t2 + TimeDelta::seconds(300);
    daemon.check_external_drain(t3).await;
    let st = drain.status(t3);
    assert!(st.ready_to_restart && st.timed_out && !st.drained);
    assert_eq!(st.active_acp_runs, vec!["run-acp-ext-stuck".to_owned()]);
    assert_eq!(st.waited_secs, 300);
    let trail =
        std::fs::read_to_string(home.state_dir().join("self-restart-drains.jsonl")).unwrap();
    assert!(
        trail.contains("\"outcome\":\"timeout\"")
            && trail.contains("run-acp-ext-stuck")
            && trail.contains("\"installed_commit\":\"333333333333\""),
        "{trail}"
    );

    // 4. Zero active ACP runs: marks `ready_to_restart: true` immediately on first check,
    //    records `"drained"` with `waited_secs: 0`, and briefly holds claims for restart.
    daemon.state.managed_runs.remove(&stuck_id);
    let t4 = t3 + TimeDelta::seconds(SELF_RESTART_DRAIN_SECS + 1);
    drain.request(
        DrainRequest {
            timeout_secs: Some(300),
            target_commit: Some("444444444444".into()),
            reason: Some("upgrade".into()),
        },
        t4,
        SELF_RESTART_DRAIN_SECS,
    );
    daemon.check_external_drain(t4).await;
    let st = drain.status(t4);
    assert!(st.ready_to_restart && st.drained && !st.timed_out && st.waited_secs == 0);
    assert!(daemon.self_restart_draining(t4 + TimeDelta::seconds(1)));
}

#[tokio::test]
async fn external_drain_trail_write_failure_does_not_hold_claims_or_stall_restart() {
    use crate::relay::{DrainControl, DrainRequest};

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    // Create a directory at the trail file path so opening it for append fails.
    std::fs::create_dir_all(home.state_dir().join("self-restart-drains.jsonl")).unwrap();

    let dev: DeviceName = "mac-air".parse().unwrap();
    let client = Client::new("http://127.0.0.1:9", "tok".into(), None, None).unwrap();
    let ctx = Ctx {
        home,
        config: Config {
            server: Some("http://127.0.0.1:9".into()),
            device: Some(dev.clone()),
            ..Config::default()
        },
        device: dev,
        client,
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let drain = Arc::new(DrainControl::new());
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None)).with_drain_control(Arc::clone(&drain));

    let t0 = chrono::Utc::now();
    let acp_run_id: RunId = "run-acp-unwritable".parse().unwrap();
    daemon.state.managed_runs.insert(
        acp_run_id.clone(),
        ManagedRun {
            run_id: acp_run_id,
            board: "agent-board".parse().unwrap(),
            task_id: None,
            tasks: vec![],
            kind: RunKind::Review,
            runner: "acp".into(),
            native_id: Some("sess-unwritable".into()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "review".into(),
            started_at: t0,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );
    drain.request(DrainRequest::default(), t0, SELF_RESTART_DRAIN_SECS);
    daemon.check_external_drain(t0).await;
    let st = drain.status(t0);
    assert!(
        st.ready_to_restart && !st.draining,
        "Trail Rule failure must neither hold claims nor stall restart: {st:?}"
    );
    assert!(!daemon.self_restart_draining(t0));
}

#[tokio::test]
async fn maybe_trigger_self_restart_is_suppressed_during_external_deploy_drain() {
    use crate::relay::{DrainControl, DrainRequest};
    use std::sync::Mutex;

    struct CountingRestarter {
        running: String,
        installed: String,
        triggers: Arc<Mutex<Vec<(String, String)>>>,
    }
    impl SelfRestarter for CountingRestarter {
        fn running_commit(&self) -> &str {
            &self.running
        }
        fn installed_commit(&self) -> BoxFuture<'_, Option<String>> {
            let installed = self.installed.clone();
            Box::pin(async move { Some(installed) })
        }
        fn trigger_restart(&self, running: &str, installed: &str) -> Result<()> {
            self.triggers
                .lock()
                .unwrap()
                .push((running.to_owned(), installed.to_owned()));
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let dev: DeviceName = "test-mac".parse().unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config: Config {
            server: Some("http://127.0.0.1:1".into()),
            device: Some(dev.clone()),
            ..Config::default()
        },
        client: Client::new("http://127.0.0.1:1", "tok".into(), None, None).unwrap(),
        device: dev,
        repo: crate::identity::RepoInfo::default(),
        known: None,
    };
    let triggers = Arc::new(Mutex::new(Vec::new()));
    let drain = Arc::new(DrainControl::new());
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None))
        .with_self_restarter(CountingRestarter {
            running: "111111111111".into(),
            installed: "222222222222".into(),
            triggers: Arc::clone(&triggers),
        })
        .with_drain_control(Arc::clone(&drain));
    let t0 = chrono::Utc::now();

    let acp_run_id: RunId = "run-acp-race-test".parse().unwrap();
    daemon.state.managed_runs.insert(
        acp_run_id.clone(),
        ManagedRun {
            run_id: acp_run_id.clone(),
            board: "agent-board".parse().unwrap(),
            task_id: None,
            tasks: vec![],
            kind: RunKind::Review,
            runner: "acp".into(),
            native_id: Some("sess-race-1".into()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "review race".into(),
            started_at: t0,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );

    // 1. External deploy drain is active while an ACP run is in flight.
    drain.request(
        DrainRequest {
            timeout_secs: Some(300),
            target_commit: Some("222222222222".into()),
            reason: Some("upgrade".into()),
        },
        t0,
        SELF_RESTART_DRAIN_SECS,
    );
    daemon.check_external_drain(t0).await;
    daemon.self_restart_needed = true;
    daemon.maybe_trigger_self_restart(t0).await;
    assert!(
        triggers.lock().unwrap().is_empty(),
        "must not trigger self-restart while external deploy drain is active"
    );
    assert!(
        daemon.self_restart_drain_started_at.is_none(),
        "must not open a competing self_restart drain while external drain owns restart"
    );
    assert!(daemon.self_restart_needed);

    // 2. Active ACP run finishes (reaping a Review run sets self_restart_needed).
    //    Even before check_external_drain transitions the drain to Drained, AND throughout
    //    the post-drain restart hold window, detached self-restart must stay suppressed.
    daemon.state.managed_runs.remove(&acp_run_id);
    let t1 = t0 + TimeDelta::seconds(137);
    daemon.maybe_trigger_self_restart(t1).await;
    assert!(
        triggers.lock().unwrap().is_empty(),
        "must not fire detached self-restart right before external drain completes"
    );
    daemon.check_external_drain(t1).await;
    assert!(drain.status(t1).ready_to_restart);
    daemon.maybe_trigger_self_restart(t1).await;
    daemon
        .maybe_trigger_self_restart(t1 + TimeDelta::seconds(SELF_RESTART_DRAIN_SECS - 1))
        .await;
    assert!(
        triggers.lock().unwrap().is_empty(),
        "must stay suppressed throughout the post-drain restart hold window"
    );
    assert!(daemon.self_restart_needed);
    let trail =
        std::fs::read_to_string(home.state_dir().join("self-restart-drains.jsonl")).unwrap();
    assert!(
        !trail.contains("\"trigger\":\"self_restart\""),
        "must not write competing self_restart trail events during external drain:\n{trail}"
    );

    // 3. If the external deployer never stops the daemon and the post-drain hold window
    //    expires, self-restart resumes on the next check.
    let t2 = t1 + TimeDelta::seconds(SELF_RESTART_DRAIN_SECS);
    daemon.maybe_trigger_self_restart(t2).await;
    assert_eq!(
        *triggers.lock().unwrap(),
        vec![("111111111111".into(), "222222222222".into())],
        "self-restart should resume once external post-drain hold window expires"
    );
    assert!(!daemon.self_restart_needed);

    // 4. External drain finishing via timeout also suppresses self-restart during its
    //    post-drain hold window.
    triggers.lock().unwrap().clear();
    daemon.self_restart_triggered_at = None;
    let stuck_id: RunId = "run-acp-race-stuck".parse().unwrap();
    daemon.state.managed_runs.insert(
        stuck_id.clone(),
        ManagedRun {
            run_id: stuck_id.clone(),
            board: "agent-board".parse().unwrap(),
            task_id: None,
            tasks: vec![],
            kind: RunKind::Review,
            runner: "acp".into(),
            native_id: Some("sess-race-2".into()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "review race stuck".into(),
            started_at: t2,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );
    let t3 = t2 + TimeDelta::seconds(SELF_RESTART_DRAIN_SECS + 1);
    drain.request(
        DrainRequest {
            timeout_secs: Some(60),
            target_commit: Some("222222222222".into()),
            reason: Some("upgrade".into()),
        },
        t3,
        SELF_RESTART_DRAIN_SECS,
    );
    daemon.check_external_drain(t3).await;
    let t4 = t3 + TimeDelta::seconds(60);
    daemon.check_external_drain(t4).await;
    assert!(drain.status(t4).timed_out);
    daemon.state.managed_runs.remove(&stuck_id);
    daemon.self_restart_needed = true;
    daemon
        .maybe_trigger_self_restart(t4 + TimeDelta::seconds(5))
        .await;
    assert!(
        triggers.lock().unwrap().is_empty(),
        "must stay suppressed during post-timeout external drain hold window"
    );
}

#[tokio::test]
async fn daemon_stop_preempts_in_flight_acp_runs_with_trail_and_partial_tokens() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-30T12:00:00Z".parse().unwrap();
    let board: BoardSlug = "agent-board".parse().unwrap();

    let acp_mem_run: RunId = "run-stop-acp-mem".parse().unwrap();
    let acp_transcript_run: RunId = "run-stop-acp-transcript".parse().unwrap();
    let acp_retry_run: RunId = "run-stop-acp-retry".parse().unwrap();
    let t3_run: RunId = "run-stop-t3-keep".parse().unwrap();

    // Write partial mid-turn transcript usage for `acp_transcript_run` and `acp_retry_run`.
    let transcript_dir = home.state_dir().join("transcripts");
    std::fs::create_dir_all(&transcript_dir).unwrap();
    std::fs::write(
        transcript_dir.join(format!("{acp_transcript_run}.jsonl")),
        concat!(
            r#"{"dir":"agent","payload":{"method":"session/update","params":{"update":{"usage":{"inputTokens":12000,"cachedReadTokens":38000,"outputTokens":750,"thoughtTokens":180}}}}}"#,
            "\n",
        ),
    )
    .unwrap();
    std::fs::write(
        transcript_dir.join(format!("{acp_retry_run}.jsonl")),
        concat!(
            r#"{"dir":"agent","payload":{"method":"session/update","params":{"update":{"usage":{"inputTokens":4000,"cachedReadTokens":6000,"outputTokens":200,"thoughtTokens":50}}}}}"#,
            "\n",
        ),
    )
    .unwrap();

    for rid in [&acp_mem_run, &acp_transcript_run] {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": rid,
                    "board": board,
                    "kind": "review",
                    "origin": "managed",
                    "device": "test-mac",
                    "runner": "acp",
                    "state": "preempted",
                    "cost_units": 2,
                    "created_at": now.to_rfc3339(),
                    "updated_at": now.to_rfc3339()
                }),
            ),
        );
    }
    // Transient 502 for `acp_retry_run` during stop -> deferred via pending_terminal_sync.
    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{acp_retry_run}")),
        (
            StatusCode::BAD_GATEWAY,
            serde_json::json!({ "error": "temporary outage" }),
        ),
    );

    let fake_acp = Arc::new(crate::runner::FakeRunner::new("acp"));
    fake_acp.set_status(
        "sess-mem",
        RunnerStatus {
            state: RunnerState::Running,
            runnable: true,
            busy: true,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(dir.path().to_path_buf()),
            runs: Some(1),
            reason: None,
        },
    );
    fake_acp.set_token_usage(
        "sess-mem",
        RunTokenUsage {
            tokens_in: 90_000,
            cached_tokens: 60_000,
            tokens_out: 1_500,
            reasoning_tokens: 300,
        },
    );

    let mut daemon = srv
        .make_daemon(
            &home,
            Config::default(),
            UsageSource::Antigravity {
                cli_bin: None,
                snapshots: vec![],
            },
        )
        .with_clock(Arc::new(move || now));
    daemon.runners.register(fake_acp);

    // Seed active backoffs to verify stop preemption does NOT clear them.
    daemon.runner_auth_backoffs.record(
        "acp".to_owned(),
        TimeDelta::seconds(120),
        now + TimeDelta::seconds(120),
        1,
        "auth_required".to_owned(),
    );
    daemon.llm_spawn_backoffs.entries.insert(
        LlmSpawnKey {
            kind: RunKind::Review,
            board: board.clone(),
            task_id: None,
            runner: "acp".to_owned(),
        },
        LlmSpawnFailEntry {
            until: now + TimeDelta::seconds(120),
            attempts: 1,
            observed_at: now,
            task_stamp: None,
            hold_kind: false,
        },
    );

    for (rid, native, runner_name) in [
        (&acp_mem_run, "sess-mem", "acp"),
        (&acp_transcript_run, "sess-tr", "acp"),
        (&acp_retry_run, "sess-retry", "acp"),
        (&t3_run, "thr-keep", "t3"),
    ] {
        let managed = ManagedRun {
            run_id: rid.clone(),
            board: board.clone(),
            kind: RunKind::Review,
            task_id: None,
            tasks: vec![],
            runner: runner_name.to_owned(),
            native_id: Some(native.to_owned()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: Some(dir.path().to_path_buf()),
            branch: None,
            cost_units: 2,
            title: format!("review {rid}"),
            started_at: now - TimeDelta::seconds(60),
            last_renewed_at: Some(now - TimeDelta::seconds(10)),
            lease_expires_at: Some(now + TimeDelta::minutes(2)),
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        };
        daemon
            .db
            .upsert_local_run(&local_run_from_managed(&managed, now))
            .unwrap();
        daemon.state.managed_runs.insert(rid.clone(), managed);
    }

    daemon.stop().await.unwrap();

    // Non-ACP (T3) runs survive daemon stop untouched; all ACP runs are removed.
    assert!(daemon.state.managed_runs.contains_key(&t3_run));
    assert!(!daemon.state.managed_runs.contains_key(&acp_mem_run));
    assert!(!daemon.state.managed_runs.contains_key(&acp_transcript_run));
    assert!(!daemon.state.managed_runs.contains_key(&acp_retry_run));

    // Backoffs remain active (never cleared on preemption).
    assert!(daemon.runner_auth_backoffs.is_backed_off("acp", now));
    assert!(!daemon.llm_spawn_backoffs.entries.is_empty());

    // Server received `preempted` with exact partial tokens (never `succeeded`).
    let bodies = srv.bodies.lock().unwrap().clone();
    let mem_patch = bodies
        .iter()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{acp_mem_run}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected PATCH for in-memory ACP run");
    assert_eq!(mem_patch["state"], "preempted");
    assert_eq!(
        mem_patch["outcome"],
        serde_json::json!({
            "tokens_in": 90_000,
            "cached_tokens": 60_000,
            "tokens_out": 1_500,
            "reasoning_tokens": 300,
            "warm_cache_hit": true,
        })
    );

    let tr_patch = bodies
        .iter()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{acp_transcript_run}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected PATCH for transcript-fallback ACP run");
    assert_eq!(tr_patch["state"], "preempted");
    assert_eq!(
        tr_patch["outcome"],
        serde_json::json!({
            "tokens_in": 50_000,
            "cached_tokens": 38_000,
            "tokens_out": 750,
            "reasoning_tokens": 180,
            "warm_cache_hit": true,
        })
    );

    // `daemon.db` marks settled ACP runs `Orphaned` (pid cleared); 502 run holds
    // `pending_terminal_sync` with `Preempted` + partial tokens for next startup.
    for rid in [&acp_mem_run, &acp_transcript_run] {
        let row = daemon.db.get_local_run(rid.as_str()).unwrap().unwrap();
        assert_eq!(row.state, LocalRunState::Orphaned, "{rid}: {row:?}");
        assert_eq!(row.pid, None);
    }
    let retry_row = daemon
        .db
        .get_local_run(acp_retry_run.as_str())
        .unwrap()
        .unwrap();
    assert_eq!(retry_row.state, LocalRunState::Running);
    let pending = parse_pending_terminal_sync(retry_row.meta_json.as_deref())
        .expect("expected pending_terminal_sync after 502 on stop");
    assert_eq!(pending.server_state, RunState::Preempted);
    assert_eq!(pending.local_state, LocalRunState::Orphaned);
    assert_eq!(
        pending.outcome,
        Some(serde_json::json!({
            "tokens_in": 10_000,
            "cached_tokens": 6_000,
            "tokens_out": 200,
            "reasoning_tokens": 50,
            "warm_cache_hit": true,
        }))
    );

    // Trail Rule records written to `daemon-drops.jsonl` for every preempted ACP run.
    let drops: Vec<serde_json::Value> =
        std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl"))
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
    for rid in [&acp_mem_run, &acp_transcript_run, &acp_retry_run] {
        assert!(
            drops.iter().any(|v| {
                v["kind"] == "daemon_stop_acp_preempted" && v["subject"]["run_id"] == rid.as_str()
            }),
            "missing daemon_stop_acp_preempted trail record for {rid}: {drops:?}"
        );
    }

    // Server recovers -> reconcile_stale_local_runs finishes the deferred Preempted PATCH.
    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{acp_retry_run}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": acp_retry_run,
                "board": board,
                "kind": "review",
                "origin": "managed",
                "device": "test-mac",
                "runner": "acp",
                "state": "preempted",
                "cost_units": 2,
                "created_at": now.to_rfc3339(),
                "updated_at": now.to_rfc3339()
            }),
        ),
    );
    let reconciled = daemon
        .reconcile_stale_local_runs(now + TimeDelta::seconds(5))
        .await;
    assert_eq!(reconciled, 1);
    assert_eq!(
        daemon
            .db
            .get_local_run(acp_retry_run.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Orphaned
    );
}

#[tokio::test]
async fn restart_recovery_orphans_interrupted_acp_runs_with_transcript_tokens_and_preserves_backoffs()
 {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-30T13:00:00Z".parse().unwrap();
    let board: BoardSlug = "agent-board".parse().unwrap();

    let tracked_run: RunId = "run-crash-acp-tracked".parse().unwrap();
    let untracked_run: RunId = "run-crash-acp-untracked".parse().unwrap();

    // Write partial mid-turn ACP transcripts for both crashed runs.
    let transcript_dir = home.state_dir().join("transcripts");
    std::fs::create_dir_all(&transcript_dir).unwrap();
    std::fs::write(
        transcript_dir.join(format!("{tracked_run}.jsonl")),
        concat!(
            r#"{"dir":"agent","payload":{"method":"session/update","params":{"update":{"usage":{"inputTokens":25000,"cachedReadTokens":75000,"outputTokens":1200,"thoughtTokens":350}}}}}"#,
            "\n",
        ),
    )
    .unwrap();
    std::fs::write(
        transcript_dir.join(format!("{untracked_run}.jsonl")),
        concat!(
            r#"{"dir":"agent","payload":{"method":"session/update","params":{"update":{"usage":{"inputTokens":8000,"cachedReadTokens":22000,"outputTokens":400,"thoughtTokens":90}}}}}"#,
            "\n",
        ),
    )
    .unwrap();

    for rid in [&tracked_run, &untracked_run] {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": rid,
                    "board": board,
                    "kind": "review",
                    "origin": "managed",
                    "device": "test-mac",
                    "runner": "acp",
                    "state": "orphaned",
                    "cost_units": 2,
                    "created_at": now.to_rfc3339(),
                    "updated_at": now.to_rfc3339()
                }),
            ),
        );
    }
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), format!("/v1/runs/{untracked_run}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": untracked_run,
                "board": board,
                "kind": "review",
                "origin": "managed",
                "device": "air",
                "runner": "acp",
                "state": "running",
                "cost_units": 2,
                "created_at": (now - TimeDelta::seconds(90)).to_rfc3339(),
                "started_at": (now - TimeDelta::seconds(85)).to_rfc3339(),
                "updated_at": (now - TimeDelta::seconds(30)).to_rfc3339()
            }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );

    let mut daemon = srv
        .make_daemon(
            &home,
            Config::default(),
            UsageSource::Antigravity {
                cli_bin: None,
                snapshots: vec![],
            },
        )
        .with_clock(Arc::new(move || now));

    // Register a fresh real AcpRunner backed by daemon.db (simulating post-crash restart).
    let acp_runner = Arc::new(crate::acp_runner::AcpRunner::new(
        crate::config::AcpRunnerConfig::default(),
        home.clone(),
        daemon.db.clone(),
    ));
    daemon.runners.register(acp_runner);

    // Seed active backoffs so we verify recovery never clears them.
    daemon.runner_auth_backoffs.record(
        "acp".to_owned(),
        TimeDelta::seconds(120),
        now + TimeDelta::seconds(120),
        1,
        "auth_required".to_owned(),
    );
    daemon.llm_spawn_backoffs.entries.insert(
        LlmSpawnKey {
            kind: RunKind::Review,
            board: board.clone(),
            task_id: None,
            runner: "acp".to_owned(),
        },
        LlmSpawnFailEntry {
            until: now + TimeDelta::seconds(120),
            attempts: 1,
            observed_at: now,
            task_stamp: None,
            hold_kind: false,
        },
    );

    // 1. Tracked in `managed_runs` + dead pre-restart `Running` row in `local_runs`.
    let tracked_managed = ManagedRun {
        run_id: tracked_run.clone(),
        board: board.clone(),
        kind: RunKind::Review,
        task_id: None,
        tasks: vec![],
        runner: "acp".to_owned(),
        native_id: Some("sess-crash-tracked".to_owned()),
        agent_id: Some("antigravity:sess-crash-tracked".parse().unwrap()),
        repo: None,
        project: None,
        worktree_id: None,
        worktree_path: Some(dir.path().to_path_buf()),
        branch: None,
        cost_units: 2,
        title: "crashed review tracked".to_owned(),
        started_at: now - TimeDelta::seconds(120),
        last_renewed_at: Some(now - TimeDelta::seconds(30)),
        lease_expires_at: Some(now + TimeDelta::minutes(2)),
        noted: false,
        waiting_external: false,
        last_event_seq: 0,
    };
    let mut tracked_local = local_run_from_managed(&tracked_managed, now);
    tracked_local.pid = Some(999_998);
    daemon.db.upsert_local_run(&tracked_local).unwrap();
    daemon
        .state
        .managed_runs
        .insert(tracked_run.clone(), tracked_managed);

    // 2. Untracked in `managed_runs`, dead pre-restart `Running` row in `local_runs`.
    daemon
        .db
        .upsert_local_run(&LocalRunRecord {
            run_id: untracked_run.to_string(),
            task_id: None,
            board: board.clone(),
            kind: "review".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-crash-untracked".to_owned()),
            worktree_path: Some(dir.path().to_path_buf()),
            branch: None,
            cost_units: 2,
            pid: Some(999_999),
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: None,
            created_at: now - TimeDelta::seconds(90),
            updated_at: now - TimeDelta::seconds(30),
            meta_json: None,
        })
        .unwrap();

    daemon.renew_runs(now).await.unwrap();
    let reconciled = daemon.reconcile_stale_local_runs(now).await;
    assert_eq!(reconciled, 1);

    // Neither path cleared `llm_spawn_backoffs` or `runner_auth_backoffs`.
    assert!(daemon.runner_auth_backoffs.is_backed_off("acp", now));
    assert!(!daemon.llm_spawn_backoffs.entries.is_empty());

    // Both runs were finalized on server as `orphaned` (never `succeeded` or `failed`)
    // with their partial transcript tokens preserved.
    let bodies = srv.bodies.lock().unwrap().clone();
    let tracked_patch = bodies
        .iter()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{tracked_run}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected PATCH for tracked crashed ACP run");
    assert_eq!(tracked_patch["state"], "orphaned");
    assert_eq!(
        tracked_patch["outcome"],
        serde_json::json!({
            "tokens_in": 100_000,
            "cached_tokens": 75_000,
            "tokens_out": 1_200,
            "reasoning_tokens": 350,
            "warm_cache_hit": true,
        })
    );

    let untracked_patch = bodies
        .iter()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{untracked_run}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected PATCH for untracked crashed ACP run");
    assert_eq!(untracked_patch["state"], "orphaned");
    assert_eq!(
        untracked_patch["outcome"],
        serde_json::json!({
            "tokens_in": 30_000,
            "cached_tokens": 22_000,
            "tokens_out": 400,
            "reasoning_tokens": 90,
            "warm_cache_hit": true,
        })
    );

    // Both `local_runs` rows are marked `Orphaned` with `pid = None`.
    for rid in [&tracked_run, &untracked_run] {
        let row = daemon.db.get_local_run(rid.as_str()).unwrap().unwrap();
        assert_eq!(row.state, LocalRunState::Orphaned, "{rid}: {row:?}");
        assert_eq!(row.pid, None);
    }

    // Trail Rule records written to `daemon-drops.jsonl`.
    let drops: Vec<serde_json::Value> =
        std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl"))
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
    assert!(
        drops.iter().any(|v| {
            v["kind"] == "managed_run_interrupted" && v["subject"]["run_id"] == tracked_run.as_str()
        }),
        "missing managed_run_interrupted trail record: {drops:?}"
    );
    assert!(
        drops.iter().any(|v| {
            v["kind"] == "reconcile_stale_local_run"
                && v["subject"]["run_id"] == untracked_run.as_str()
        }),
        "missing reconcile_stale_local_run trail record: {drops:?}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_stop_preempts_live_acp_child_process_and_preserves_mid_turn_tokens() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-30T14:00:00Z".parse().unwrap();
    let board: BoardSlug = "agent-board".parse().unwrap();
    let run_id: RunId = "run-live-acp-stop".parse().unwrap();

    let script_path = dir.path().join("slow-acp.sh");
    let ready_file = dir.path().join("turn-started");
    let script = format!(
        r#"#!/bin/sh
trap '' TERM
while IFS= read -r line; do
  case "$line" in
*'"method":"initialize"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
  ;;
*'"method":"session/new"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"sess-live-stop"}}}}'
  ;;
*'"method":"session/prompt"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-live-stop","update":{{"usage":{{"inputTokens":15000,"cachedReadTokens":45000,"outputTokens":800,"thoughtTokens":220}}}}}}}}'
  printf 'ready' > "{ready}"
  sleep 30
  ;;
  esac
done
"#,
        ready = ready_file.display(),
    );
    crate::test_script::write_script(&script_path, &script);

    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": run_id,
                "board": board,
                "kind": "review",
                "origin": "managed",
                "device": "test-mac",
                "runner": "acp",
                "state": "preempted",
                "cost_units": 2,
                "created_at": now.to_rfc3339(),
                "updated_at": now.to_rfc3339()
            }),
        ),
    );

    let mut daemon = srv
        .make_daemon(
            &home,
            Config::default(),
            UsageSource::Antigravity {
                cli_bin: None,
                snapshots: vec![],
            },
        )
        .with_clock(Arc::new(move || now));

    let acp_runner = Arc::new(crate::acp_runner::AcpRunner::new(
        crate::config::AcpRunnerConfig {
            bin: Some(script_path),
            ..crate::config::AcpRunnerConfig::default()
        },
        home.clone(),
        daemon.db.clone(),
    ));
    daemon
        .runners
        .register(Arc::clone(&acp_runner) as Arc<dyn Runner>);

    let spec = crate::runner::RunSpec {
        run_id: run_id.to_string(),
        title: "live acp review".to_owned(),
        prompt: "review PR".to_owned(),
        model: None,
        worktree: None,
        metadata: BTreeMap::from([
            ("board".to_owned(), board.to_string()),
            ("kind".to_owned(), "review".to_owned()),
        ]),
    };
    let handle = acp_runner.spawn(&spec, dir.path()).await.unwrap();

    // Wait until the live ACP child has emitted mid-turn usage and entered sleep.
    for _ in 0..100 {
        if ready_file.exists() && acp_runner.token_usage(&handle).is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        acp_runner.token_usage(&handle).is_some(),
        "expected live ACP child to report mid-turn usage before stop"
    );
    let child_rec = daemon.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    let child_pid = child_rec.pid;
    let check_ctx = crate::process_identity::ProcessGuardContext {
        home: &home,
        now,
        run_id: run_id.as_str(),
        action: "test_check",
    };
    assert!(
        crate::acp_runner::process_group_alive(
            child_pid,
            child_rec.process_identity.as_ref(),
            &check_ctx,
        ),
        "expected live ACP child pid {child_pid:?} before Daemon::stop"
    );

    daemon.state.managed_runs.insert(
        run_id.clone(),
        ManagedRun {
            run_id: run_id.clone(),
            board: board.clone(),
            kind: RunKind::Review,
            task_id: None,
            tasks: vec![],
            runner: "acp".to_owned(),
            native_id: Some(handle.native_id.clone()),
            agent_id: handle.agent_id.clone(),
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: Some(dir.path().to_path_buf()),
            branch: None,
            cost_units: 2,
            title: "live acp review".to_owned(),
            started_at: now - TimeDelta::seconds(30),
            last_renewed_at: Some(now - TimeDelta::seconds(5)),
            lease_expires_at: Some(now + TimeDelta::minutes(2)),
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );

    daemon.stop().await.unwrap();

    // Child process group was torn down cleanly.
    assert!(
        !child_pid.is_some_and(crate::process_identity::raw_process_group_exists),
        "expected ACP child pid {child_pid:?} to be terminated on Daemon::stop"
    );

    // Server received `preempted` with the mid-turn partial token usage.
    let bodies = srv.bodies.lock().unwrap().clone();
    let patch = bodies
        .iter()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_id}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected PATCH for live ACP run on stop");
    assert_eq!(patch["state"], "preempted");
    assert_eq!(
        patch["outcome"],
        serde_json::json!({
            "tokens_in": 60_000,
            "cached_tokens": 45_000,
            "tokens_out": 800,
            "reasoning_tokens": 220,
            "warm_cache_hit": true,
        })
    );

    // `daemon.db` row is `Orphaned` with `pid = None`.
    let row = daemon.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    assert_eq!(row.state, LocalRunState::Orphaned);
    assert_eq!(row.pid, None);

    // Trail Rule record exists.
    let drops = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap();
    assert!(
        drops.contains("daemon_stop_acp_preempted") && drops.contains(run_id.as_str()),
        "missing daemon_stop_acp_preempted trail entry: {drops}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_stop_terminates_live_acp_child_when_stop_budget_is_zero() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-30T14:15:00Z".parse().unwrap();
    let board: BoardSlug = "agent-board".parse().unwrap();
    let run_id: RunId = "run-live-acp-zero-budget".parse().unwrap();

    let script_path = dir.path().join("zero-budget-acp.sh");
    let ready_file = dir.path().join("turn-started");
    let script = format!(
        r#"#!/bin/sh
trap '' TERM
while IFS= read -r line; do
  case "$line" in
*'"method":"initialize"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
  ;;
*'"method":"session/new"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"sess-zero-budget"}}}}'
  ;;
*'"method":"session/prompt"'*)
  printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-zero-budget","update":{{"usage":{{"inputTokens":8000,"cachedReadTokens":12000,"outputTokens":300,"thoughtTokens":50}}}}}}}}'
  printf 'ready' > "{ready}"
  sleep 30
  ;;
  esac
done
"#,
        ready = ready_file.display(),
    );
    crate::test_script::write_script(&script_path, &script);

    let mut daemon = srv
        .make_daemon(
            &home,
            Config::default(),
            UsageSource::Antigravity {
                cli_bin: None,
                snapshots: vec![],
            },
        )
        .with_clock(Arc::new(move || now));
    daemon.timing.stop_budget = Duration::ZERO;

    let acp_runner = Arc::new(crate::acp_runner::AcpRunner::new(
        crate::config::AcpRunnerConfig {
            bin: Some(script_path),
            ..crate::config::AcpRunnerConfig::default()
        },
        home.clone(),
        daemon.db.clone(),
    ));
    daemon
        .runners
        .register(Arc::clone(&acp_runner) as Arc<dyn Runner>);

    let spec = crate::runner::RunSpec {
        run_id: run_id.to_string(),
        title: "zero budget acp review".to_owned(),
        prompt: "review PR".to_owned(),
        model: None,
        worktree: None,
        metadata: BTreeMap::from([
            ("board".to_owned(), board.to_string()),
            ("kind".to_owned(), "review".to_owned()),
        ]),
    };
    let handle = acp_runner.spawn(&spec, dir.path()).await.unwrap();

    for _ in 0..100 {
        if ready_file.exists() && acp_runner.token_usage(&handle).is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        acp_runner.token_usage(&handle).is_some(),
        "expected live ACP child to report mid-turn usage before stop"
    );
    let child_rec = daemon.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    let child_pid = child_rec.pid;
    let check_ctx = crate::process_identity::ProcessGuardContext {
        home: &home,
        now,
        run_id: run_id.as_str(),
        action: "test_check",
    };
    assert!(
        crate::acp_runner::process_group_alive(
            child_pid,
            child_rec.process_identity.as_ref(),
            &check_ctx,
        ),
        "expected live ACP child pid {child_pid:?} before Daemon::stop"
    );

    daemon.state.managed_runs.insert(
        run_id.clone(),
        ManagedRun {
            run_id: run_id.clone(),
            board: board.clone(),
            kind: RunKind::Review,
            task_id: None,
            tasks: vec![],
            runner: "acp".to_owned(),
            native_id: Some(handle.native_id.clone()),
            agent_id: handle.agent_id.clone(),
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: Some(dir.path().to_path_buf()),
            branch: None,
            cost_units: 2,
            title: "zero budget acp review".to_owned(),
            started_at: now - TimeDelta::seconds(30),
            last_renewed_at: Some(now - TimeDelta::seconds(5)),
            lease_expires_at: Some(now + TimeDelta::minutes(2)),
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );

    daemon.stop().await.unwrap();

    // Fallback process-group termination still killed the SIGTERM-ignoring child cleanly.
    assert!(
        !child_pid.is_some_and(crate::process_identity::raw_process_group_exists),
        "expected ACP child pid {child_pid:?} to be terminated even with zero stop_budget"
    );

    // Because `stop_budget == 0` exhausted `patch_budget`, `daemon.db` keeps the row
    // non-terminal (`Running`, NOT overwritten with `Failed` by `run_supervisor`) with
    // `pid = None` and `pending_terminal_sync` queued for `reconcile_stale_local_runs`.
    let row = daemon.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    assert_eq!(row.state, LocalRunState::Running);
    assert_eq!(row.pid, None);
    let meta: serde_json::Value = serde_json::from_str(row.meta_json.as_deref().unwrap()).unwrap();
    assert_eq!(meta["pending_terminal_sync"]["server_state"], "preempted");
    assert_eq!(meta["pending_terminal_sync"]["local_state"], "orphaned");
    assert_eq!(
        meta["pending_terminal_sync"]["outcome"],
        serde_json::json!({
            "tokens_in": 20_000,
            "cached_tokens": 12_000,
            "tokens_out": 300,
            "reasoning_tokens": 50,
            "warm_cache_hit": true,
        })
    );

    // Trail Rule record exists.
    let drops = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap();
    assert!(
        drops.contains("daemon_stop_acp_preempted") && drops.contains(run_id.as_str()),
        "missing daemon_stop_acp_preempted trail entry: {drops}"
    );
}

#[tokio::test]
async fn graceful_drain_covers_active_managed_worker_and_forced_stop_records_trail_note() {
    use crate::relay::{DrainControl, DrainRequest};
    use crate::runner::{FakeRunner, RunnerStatus};

    struct StubRestarter;
    impl SelfRestarter for StubRestarter {
        fn running_commit(&self) -> &str {
            "111111111111"
        }
        fn installed_commit(&self) -> BoxFuture<'_, Option<String>> {
            Box::pin(async { Some("222222222222".to_owned()) })
        }
        fn trigger_restart(&self, _running: &str, _installed: &str) -> Result<()> {
            Ok(())
        }
    }

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let t0: Timestamp = "2026-12-26T04:20:00Z".parse().unwrap();

    let board: BoardSlug = "agent-board".parse().unwrap();
    let tid: TaskId = "agent-board-888".parse().unwrap();
    let worker_run_id: RunId = "run-worker-drain-1".parse().unwrap();
    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{worker_run_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": worker_run_id,
                    "task_id": tid,
                    "board": board,
                    "kind": "worker",
                    "origin": "managed",
                    "device": "test-mac",
                    "runner": "acp",
                    "state": "preempted",
                    "cost_units": 2,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }),
            ),
        );
        responses.insert(
            ("POST".to_owned(), format!("/v1/tasks/{tid}/notes")),
            (
                StatusCode::CREATED,
                serde_json::json!({
                    "id": 99,
                    "task": tid,
                    "agent": "dispatch:test-mac",
                    "kind": "note",
                    "text": "ok",
                    "at": t0.to_rfc3339(),
                }),
            ),
        );
    }

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    fake_acp.set_status(
        "sess-worker-1",
        RunnerStatus {
            state: RunnerState::Running,
            runnable: true,
            busy: true,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(dir.path().to_path_buf()),
            runs: Some(1),
            reason: None,
        },
    );
    let drain = Arc::new(DrainControl::new());
    let mut daemon = srv
        .make_daemon(&home, Config::default(), UsageSource::Server)
        .with_self_restarter(StubRestarter)
        .with_drain_control(Arc::clone(&drain))
        .with_clock(Arc::new(move || t0 + TimeDelta::seconds(300)));
    daemon.runners.register(fake_acp);

    let managed_worker = ManagedRun {
        run_id: worker_run_id.clone(),
        board: board.clone(),
        kind: RunKind::Worker,
        task_id: Some(tid.clone()),
        tasks: vec![tid.clone()],
        runner: "acp".to_owned(),
        native_id: Some("sess-worker-1".to_owned()),
        agent_id: Some("antigravity:run-worker-drain-1".parse().unwrap()),
        repo: None,
        project: None,
        worktree_id: None,
        worktree_path: Some(dir.path().to_path_buf()),
        branch: Some("task/agent-board-888".to_owned()),
        cost_units: 2,
        title: "agent-board-888 worker".to_owned(),
        started_at: t0 - TimeDelta::minutes(5),
        last_renewed_at: Some(t0 - TimeDelta::seconds(10)),
        lease_expires_at: Some(t0 + TimeDelta::minutes(2)),
        noted: true,
        waiting_external: false,
        last_event_seq: 0,
    };
    daemon
        .db
        .upsert_local_run(&local_run_from_managed(&managed_worker, t0))
        .unwrap();
    daemon
        .state
        .managed_runs
        .insert(worker_run_id.clone(), managed_worker);

    // 1. External drain holds restart while the managed worker is active and records
    //    `remaining_worker_runs` in the Trail Rule drain log.
    drain.request(
        DrainRequest {
            timeout_secs: Some(300),
            target_commit: Some("222222222222".to_owned()),
            reason: Some("upgrade".to_owned()),
        },
        t0,
        SELF_RESTART_DRAIN_SECS,
    );
    daemon.check_external_drain(t0).await;
    let st = drain.status(t0);
    assert!(st.draining && !st.ready_to_restart);
    assert_eq!(st.active_acp_runs, vec![worker_run_id.as_str().to_owned()]);
    let drain_trail =
        std::fs::read_to_string(home.state_dir().join("self-restart-drains.jsonl")).unwrap();
    assert!(
        drain_trail.contains("\"remaining_worker_runs\":[\"run-worker-drain-1\"]"),
        "expected remaining_worker_runs in drain trail: {drain_trail}"
    );

    // 2. Drain times out -> forced shutdown (`daemon.stop()`) preempts the active worker
    //    and records BOTH a local Trail Rule drop entry AND a board Trail Rule note on the task.
    let t_timeout = t0 + TimeDelta::seconds(300);
    daemon.check_external_drain(t_timeout).await;
    assert!(drain.status(t_timeout).timed_out && drain.status(t_timeout).ready_to_restart);

    daemon.stop().await.unwrap();
    assert!(!daemon.state.managed_runs.contains_key(&worker_run_id));

    let bodies = srv.bodies.lock().unwrap().clone();
    let note_post = bodies
        .iter()
        .find(|(m, p, _)| m == "POST" && p == &format!("/v1/tasks/{tid}/notes"))
        .map(|(_, _, b)| b.clone())
        .expect("expected Trail Rule board note on task during forced shutdown");
    let note_text = note_post["text"].as_str().unwrap_or_default();
    assert!(
        note_text.starts_with(FORCED_SHUTDOWN_TRAIL_PREFIX)
            && note_text.contains(worker_run_id.as_str())
            && note_text.contains("task/agent-board-888")
            && note_text.contains("preempted"),
        "unexpected forced-shutdown Trail Rule note: {note_text}"
    );

    let drops = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap();
    assert!(
        drops.contains("daemon_stop_acp_preempted") && drops.contains(worker_run_id.as_str()),
        "{drops}"
    );
}

#[tokio::test]
async fn finalize_in_flight_acp_runs_on_stop_persists_removed_runs_before_flush() {
    use crate::runner::{FakeRunner, RunnerStatus};

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let t0: Timestamp = "2026-12-30T08:57:00Z".parse().unwrap();
    let worker_run_id: RunId = "run-worker-persist-1".parse().unwrap();
    let board: BoardSlug = "fleet-hub".parse().unwrap();
    let tid: TaskId = "fleet-hub-22".parse().unwrap();

    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{worker_run_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": worker_run_id,
                    "task_id": tid,
                    "board": board,
                    "kind": "worker",
                    "origin": "managed",
                    "device": "test-mac",
                    "runner": "acp",
                    "state": "preempted",
                    "cost_units": 2,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }),
            ),
        );
        responses.insert(
            ("POST".to_owned(), format!("/v1/tasks/{tid}/notes")),
            (
                StatusCode::CREATED,
                serde_json::json!({
                    "id": 99,
                    "task": tid,
                    "agent": "dispatch:test-mac",
                    "kind": "note",
                    "text": "ok",
                    "at": t0.to_rfc3339(),
                }),
            ),
        );
    }

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    fake_acp.set_status(
        "sess-persist-1",
        RunnerStatus {
            state: RunnerState::Running,
            runnable: true,
            busy: true,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(dir.path().to_path_buf()),
            runs: Some(1),
            reason: None,
        },
    );
    let mut daemon = srv
        .make_daemon(&home, Config::default(), UsageSource::Server)
        .with_clock(Arc::new(move || t0));
    daemon.runners.register(fake_acp);

    let managed_worker = ManagedRun {
        run_id: worker_run_id.clone(),
        board: board.clone(),
        kind: RunKind::Worker,
        task_id: Some(tid.clone()),
        tasks: vec![tid.clone()],
        runner: "acp".to_owned(),
        native_id: Some("sess-persist-1".to_owned()),
        agent_id: Some("antigravity:run-worker-persist-1".parse().unwrap()),
        repo: None,
        project: None,
        worktree_id: None,
        worktree_path: Some(dir.path().to_path_buf()),
        branch: Some("task/fleet-hub-22".to_owned()),
        cost_units: 2,
        title: "fleet-hub-22 worker".to_owned(),
        started_at: t0 - TimeDelta::minutes(5),
        last_renewed_at: Some(t0 - TimeDelta::seconds(10)),
        lease_expires_at: Some(t0 + TimeDelta::minutes(2)),
        noted: true,
        waiting_external: false,
        last_event_seq: 0,
    };
    daemon
        .db
        .upsert_local_run(&local_run_from_managed(&managed_worker, t0))
        .unwrap();
    daemon
        .state
        .managed_runs
        .insert(worker_run_id.clone(), managed_worker);
    // Persist the pre-stop snapshot containing the active run.
    daemon.save_at(t0).unwrap();

    // Call `finalize_in_flight_acp_runs_on_stop` directly (simulating a hard kill during
    // `flush()` before `stop()`'s final `save()`).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    daemon
        .finalize_in_flight_acp_runs_on_stop(t0, deadline)
        .await;
    assert!(!daemon.state.managed_runs.contains_key(&worker_run_id));

    // A fresh daemon loading watch_state from `daemon.db` must NOT see the preempted run.
    let reloaded = srv.make_daemon(&home, Config::default(), UsageSource::Server);
    assert!(
        !reloaded.state.managed_runs.contains_key(&worker_run_id),
        "preempted run must already be cleared from persisted watch_state before flush()"
    );
}

fn init_test_git_repo(root: &Path) -> PathBuf {
    let origin = root.join("origin.git");
    let repo = root.join("repo");
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    std::fs::create_dir_all(&origin).unwrap();
    run_git(&origin, &["init", "--bare", "-b", "main"]);
    run_git(
        root,
        &[
            "clone",
            "--quiet",
            origin.to_str().unwrap(),
            repo.to_str().unwrap(),
        ],
    );
    std::fs::write(repo.join("README.md"), "hello\n").unwrap();
    run_git(&repo, &["add", "README.md"]);
    run_git(&repo, &["commit", "--quiet", "-m", "initial"]);
    run_git(&repo, &["push", "--quiet", "-u", "origin", "main"]);
    repo
}

#[tokio::test]
async fn preempted_acp_run_worktrees_are_reaped_on_daemon_restart() {
    use crate::runner::{FakeRunner, RunnerStatus};

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let repo = init_test_git_repo(dir.path());
    let repo_key = "github.com/syz51/agent-board";

    let t0: Timestamp = "2026-12-31T00:10:00Z".parse().unwrap();
    let t_restart = t0 + TimeDelta::seconds(30);
    let board: BoardSlug = "agent-board".parse().unwrap();
    let t_clean: TaskId = "agent-board-1181".parse().unwrap();
    let t_dirty: TaskId = "agent-board-1182".parse().unwrap();
    let t_live: TaskId = "agent-board-1183".parse().unwrap();
    let run_clean: RunId = "run-preempt-clean-1".parse().unwrap();
    let run_dirty: RunId = "run-preempt-dirty-2".parse().unwrap();
    let run_live: RunId = "run-live-t3-3".parse().unwrap();

    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("GET".to_owned(), "/v1/boards".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        responses.insert(
            ("GET".to_owned(), "/v1/runs".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        responses.insert(
            ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!({"claimed": [], "holds_summary": []}),
            ),
        );
        for (rid, tid) in [(&run_clean, &t_clean), (&run_dirty, &t_dirty)] {
            responses.insert(
                ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
                (
                    StatusCode::OK,
                    serde_json::json!({
                        "id": rid,
                        "task_id": tid,
                        "board": board,
                        "kind": "worker",
                        "origin": "managed",
                        "device": "test-mac",
                        "runner": "acp",
                        "state": "preempted",
                        "cost_units": 2,
                        "created_at": t0.to_rfc3339(),
                        "updated_at": t0.to_rfc3339(),
                    }),
                ),
            );
            responses.insert(
                ("POST".to_owned(), format!("/v1/tasks/{tid}/notes")),
                (
                    StatusCode::CREATED,
                    serde_json::json!({
                        "id": 1,
                        "task": tid,
                        "agent": "dispatch:test-mac",
                        "kind": "note",
                        "text": "ok",
                        "at": t0.to_rfc3339(),
                    }),
                ),
            );
        }
        responses.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{run_live}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": run_live,
                    "task_id": t_live,
                    "board": board,
                    "kind": "worker",
                    "origin": "managed",
                    "device": "test-mac",
                    "runner": "t3",
                    "state": "running",
                    "cost_units": 2,
                    "lease_expires_at": (t_restart + TimeDelta::minutes(3)).to_rfc3339(),
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t_restart.to_rfc3339(),
                }),
            ),
        );
    }

    let make_config = || {
        let mut cfg = Config {
            dispatch_mode: DispatchMode::Pull,
            ..Config::default()
        };
        cfg.projects.insert(repo_key.to_owned(), repo.clone());
        cfg
    };

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let fake_t3 = Arc::new(FakeRunner::new("t3"));
    let mut daemon1 = srv
        .make_daemon(&home, make_config(), UsageSource::Server)
        .with_clock(Arc::new(move || t0));
    daemon1
        .runners
        .register(Arc::clone(&fake_acp) as Arc<dyn Runner>);
    daemon1
        .runners
        .register(Arc::clone(&fake_t3) as Arc<dyn Runner>);

    // Create 3 real daemon-managed worktrees: 2 ACP runs (one clean, one dirty) + 1 live T3 run.
    let wt_clean = daemon1
        .worktrees
        .prepare_worker(&repo, Some(repo_key), &t_clean, run_clean.as_str(), t0)
        .await
        .unwrap()
        .unwrap();
    let wt_dirty = daemon1
        .worktrees
        .prepare_worker(&repo, Some(repo_key), &t_dirty, run_dirty.as_str(), t0)
        .await
        .unwrap()
        .unwrap();
    let wt_live = daemon1
        .worktrees
        .prepare_worker(&repo, Some(repo_key), &t_live, run_live.as_str(), t0)
        .await
        .unwrap()
        .unwrap();

    // Dirty the second ACP worktree with a local commit + modified file + untracked file
    // (reproducing an in-flight ACP worker interrupted mid-edit during daemon stop).
    std::fs::write(wt_dirty.path.join("README.md"), "committed change\n").unwrap();
    let git_out = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(&wt_dirty.path)
            .args(args)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    git_out(&["add", "README.md"]);
    git_out(&["commit", "--quiet", "-m", "partial work before stop"]);
    let dirty_head_sha = git_out(&["rev-parse", "HEAD"]).trim().to_owned();
    std::fs::write(
        wt_dirty.path.join("README.md"),
        "uncommitted mid-turn edit\n",
    )
    .unwrap();
    std::fs::write(wt_dirty.path.join("wip_helper.rs"), "pub fn draft() {}\n").unwrap();

    for (rid, tid, runner_name, sess, wt) in [
        (&run_clean, &t_clean, "acp", "sess-clean", &wt_clean),
        (&run_dirty, &t_dirty, "acp", "sess-dirty", &wt_dirty),
        (&run_live, &t_live, "t3", "sess-live-t3", &wt_live),
    ] {
        let status = RunnerStatus {
            state: RunnerState::Running,
            runnable: true,
            busy: true,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(wt.path.clone()),
            runs: Some(1),
            reason: None,
        };
        if runner_name == "acp" {
            fake_acp.set_status(sess, status);
        } else {
            fake_t3.set_status(sess, status);
        }
        let managed = ManagedRun {
            run_id: rid.clone(),
            board: board.clone(),
            kind: RunKind::Worker,
            task_id: Some(tid.clone()),
            tasks: vec![tid.clone()],
            runner: runner_name.to_owned(),
            native_id: Some(sess.to_owned()),
            agent_id: Some(format!("antigravity:{rid}").parse().unwrap()),
            repo: Some(repo_key.to_owned()),
            project: Some(repo.clone()),
            worktree_id: Some(wt.id.clone()),
            worktree_path: Some(wt.path.clone()),
            branch: Some(wt.branch.clone()),
            cost_units: 2,
            title: format!("{tid} worker"),
            started_at: t0 - TimeDelta::minutes(2),
            last_renewed_at: Some(t0 - TimeDelta::seconds(5)),
            lease_expires_at: Some(t0 + TimeDelta::minutes(2)),
            noted: true,
            waiting_external: false,
            last_event_seq: 0,
        };
        daemon1
            .db
            .upsert_local_run(&local_run_from_managed(&managed, t0))
            .unwrap();
        daemon1.state.managed_runs.insert(rid.clone(), managed);
    }

    // Stop daemon1: preempts both in-flight ACP runs while leaving the live T3 run intact.
    daemon1.stop().await.unwrap();
    drop(daemon1);

    // Both preempted worktrees still exist immediately after stop (shutdown doesn't block on GC).
    assert!(wt_clean.path.exists());
    assert!(wt_dirty.path.exists());
    assert!(wt_live.path.exists());

    // Simulate daemon restart: construct a fresh Daemon against the same Home and run startup
    // reconcile.
    let mut daemon2 = srv
        .make_daemon(&home, make_config(), UsageSource::Server)
        .with_clock(Arc::new(move || t_restart));
    daemon2
        .runners
        .register(Arc::clone(&fake_acp) as Arc<dyn Runner>);
    daemon2
        .runners
        .register(Arc::clone(&fake_t3) as Arc<dyn Runner>);

    daemon2.reconcile(t_restart).await.unwrap();

    // 1. Clean preempted ACP run worktree was reaped and dropped from the store.
    assert!(
        !wt_clean.path.exists(),
        "clean preempted worktree must be reaped on daemon restart"
    );
    assert_eq!(daemon2.worktrees.store().get(&wt_clean.id).unwrap(), None);

    // 2. Dirty preempted ACP run worktree was archived to state/worktree-archives/ and reaped,
    //    while preserving its local git branch and unpushed commit.
    assert!(
        !wt_dirty.path.exists(),
        "dirty preempted worktree must be archived and reaped on daemon restart"
    );
    assert_eq!(daemon2.worktrees.store().get(&wt_dirty.id).unwrap(), None);
    let branch_sha = std::process::Command::new("git")
        .current_dir(&repo)
        .args(["rev-parse", &wt_dirty.branch])
        .output()
        .unwrap();
    assert!(branch_sha.status.success());
    assert_eq!(
        String::from_utf8_lossy(&branch_sha.stdout).trim(),
        dirty_head_sha,
        "preempted branch ref and local commits must remain intact after worktree reap"
    );
    let archives: Vec<PathBuf> = std::fs::read_dir(daemon2.worktrees.worktree_archive_dir())
        .expect("worktree-archives dir must exist")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("patch"))
        .collect();
    assert_eq!(
        archives.len(),
        1,
        "expected 1 archived dirty patch: {archives:?}"
    );
    let patch_text = std::fs::read_to_string(&archives[0]).unwrap();
    assert!(
        patch_text.contains("uncommitted mid-turn edit") && patch_text.contains("pub fn draft()"),
        "archive patch must preserve both tracked diff and untracked file: {patch_text}"
    );
    let trail = std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
    assert!(
        trail.contains("\"action\":\"dirty_worktree_archived\""),
        "{trail}"
    );
    assert!(
        trail.contains("\"action\":\"archived_and_removed\""),
        "{trail}"
    );

    // 3. Active non-ACP run surviving restart kept its worktree completely untouched.
    assert!(
        wt_live.path.exists(),
        "active run worktree surviving restart must never be reaped"
    );
    assert_eq!(
        daemon2
            .worktrees
            .store()
            .get(&wt_live.id)
            .unwrap()
            .unwrap()
            .status,
        crate::worktree::WorktreeStatus::Active
    );
}

#[tokio::test]
async fn periodic_gc_reaps_closed_task_and_expired_dirty_worktrees_and_untracked_dirs() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let repo = init_test_git_repo(dir.path());
    let repo_key = "github.com/syz51/agent-board";

    let t0: Timestamp = "2026-12-31T02:00:00Z".parse().unwrap();
    let board: BoardSlug = "agent-board".parse().unwrap();
    let task_done: TaskId = "agent-board-1142".parse().unwrap();
    let task_open: TaskId = "agent-board-1143".parse().unwrap();
    let task_rev: TaskId = "agent-board-1144".parse().unwrap();

    let task_json = |id: &TaskId, status: &str| {
        let task: Task = serde_json::from_value(serde_json::json!({
            "id": id,
            "board": board,
            "title": format!("Task {id}"),
            "body": "",
            "acceptance": "",
            "priority": "p2",
            "status": status,
            "version": 1,
            "auto": true,
            "proposal": false,
            "created_by": "antigravity:test",
            "owner_stale": false,
            "blockers": [],
            "blockers_closed": true,
            "ready": false,
            "created_at": t0.to_rfc3339(),
            "updated_at": t0.to_rfc3339(),
        }))
        .unwrap();
        serde_json::to_value(board_proto::TaskDetail {
            task,
            children: Vec::new(),
            child_tasks: Vec::new(),
            blocks: Vec::new(),
            notes: Vec::new(),
            asks: Vec::new(),
            evidence: Vec::new(),
            history: Vec::new(),
            handles: BTreeMap::new(),
        })
        .unwrap()
    };
    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("GET".to_owned(), format!("/v1/tasks/{task_done}")),
            (StatusCode::OK, task_json(&task_done, "done")),
        );
        responses.insert(
            ("GET".to_owned(), format!("/v1/tasks/{task_open}")),
            (StatusCode::OK, task_json(&task_open, "open")),
        );
    }

    let mut daemon = srv.make_daemon(&home, Config::default(), UsageSource::Server);

    // 1. Completed (`succeeded`) dirty worker worktree for a `done` task.
    let wt_done = daemon
        .worktrees
        .prepare_worker(&repo, Some(repo_key), &task_done, "run-done-dirty", t0)
        .await
        .unwrap()
        .unwrap();
    std::fs::write(wt_done.path.join("leftover.rs"), "// done task edit\n").unwrap();
    daemon
        .db
        .upsert_local_run(&LocalRunRecord {
            run_id: "run-done-dirty".to_owned(),
            task_id: Some(task_done.clone()),
            board: board.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("s-done".to_owned()),
            worktree_path: Some(wt_done.path.clone()),
            branch: Some(wt_done.branch.clone()),
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Finished,
            lease_expires_at: None,
            created_at: t0,
            updated_at: t0,
            meta_json: None,
        })
        .unwrap();

    // 2. Failed dirty worker worktree for a still-open task.
    let wt_open = daemon
        .worktrees
        .prepare_worker(&repo, Some(repo_key), &task_open, "run-open-dirty", t0)
        .await
        .unwrap()
        .unwrap();
    std::fs::write(wt_open.path.join("open_wip.rs"), "// open task edit\n").unwrap();
    daemon
        .db
        .upsert_local_run(&LocalRunRecord {
            run_id: "run-open-dirty".to_owned(),
            task_id: Some(task_open.clone()),
            board: board.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("s-open".to_owned()),
            worktree_path: Some(wt_open.path.clone()),
            branch: Some(wt_open.branch.clone()),
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Failed,
            lease_expires_at: None,
            created_at: t0,
            updated_at: t0,
            meta_json: None,
        })
        .unwrap();

    // 3. Terminal review worktree with untracked `__pycache__`.
    let wt_rev = daemon
        .worktrees
        .prepare_review(
            &repo,
            Some(repo_key),
            &task_rev,
            "run-rev-dirty",
            crate::worktree::ReviewTarget::None,
            t0,
        )
        .await
        .unwrap()
        .unwrap();
    std::fs::create_dir_all(wt_rev.handle.path.join("__pycache__")).unwrap();
    std::fs::write(wt_rev.handle.path.join("__pycache__/x.pyc"), b"pyc").unwrap();
    daemon
        .db
        .upsert_local_run(&LocalRunRecord {
            run_id: "run-rev-dirty".to_owned(),
            task_id: Some(task_rev.clone()),
            board: board.clone(),
            kind: "review".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("s-rev".to_owned()),
            worktree_path: Some(wt_rev.handle.path.clone()),
            branch: Some(wt_rev.handle.branch.clone()),
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Finished,
            lease_expires_at: None,
            created_at: t0,
            updated_at: t0,
            meta_json: None,
        })
        .unwrap();

    // 4. Untracked clean worktree directly on disk without a worktrees table row.
    let untracked_path = daemon
        .worktrees
        .root()
        .join("github.com-syz51-agent-board")
        .join("run-untracked-orphan");
    let out = std::process::Command::new("git")
        .current_dir(&repo)
        .args([
            "worktree",
            "add",
            "--quiet",
            "-b",
            "task/agent-board-1145",
            untracked_path.to_str().unwrap(),
            "origin/main",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Pass 1 (t0 + 5m): untracked clean worktree is reaped immediately; dirty worktrees enter
    // DirtySkipped and stay protected during the grace window.
    let t_5m = t0 + TimeDelta::minutes(5);
    daemon.cleanup_ended_worktrees(t_5m).await;
    assert!(
        !untracked_path.exists(),
        "untracked clean worktree must be swept immediately"
    );
    assert!(
        wt_done.path.exists(),
        "fresh dirty worktree stays protected during closed-task grace"
    );
    assert!(wt_open.path.exists());
    assert!(wt_rev.handle.path.exists());

    // Pass 2 (t0 + 2h): past CLOSED_TASK_DIRTY_WORKTREE_GRACE (1h) — done-task and terminal
    // review dirty worktrees are archived and reaped; open-task dirty worktree stays until 24h.
    let t_2h = t0 + TimeDelta::hours(2);
    daemon.cleanup_ended_worktrees(t_2h).await;
    assert!(
        !wt_done.path.exists(),
        "closed-task dirty worktree must be reaped past grace"
    );
    assert!(
        !wt_rev.handle.path.exists(),
        "terminal review dirty worktree must be reaped past grace"
    );
    assert!(
        wt_open.path.exists(),
        "open-task dirty worktree stays until 24h retention"
    );

    // Pass 3 (t0 + 25h): past DIRTY_WORKTREE_RETENTION (24h) — open-task dirty worktree is
    // archived and reaped too.
    let t_25h = t0 + TimeDelta::hours(25);
    daemon.cleanup_ended_worktrees(t_25h).await;
    assert!(
        !wt_open.path.exists(),
        "expired dirty worktree must be archived and reaped past retention"
    );
}

#[tokio::test]
async fn finalize_in_flight_acp_runs_on_stop_write_ahead_survives_sigkill_during_close() {
    use crate::runner::{
        RunEvent, RunHandle, RunSpec, RunTokenUsage, Runner, RunnerStatus, SteerMessage,
    };

    /// Runner whose `close()` blocks forever to simulate systemd `SIGKILL` arriving after a
    /// tight `TimeoutStopSec=2s` while `finalize_in_flight_acp_runs_on_stop` is still closing
    /// the child process (before any network PATCH can complete).
    struct BlockingCloseAcpRunner {
        usage: RunTokenUsage,
    }

    impl Runner for BlockingCloseAcpRunner {
        fn kind(&self) -> &'static str {
            "acp"
        }

        fn spawn<'a>(
            &'a self,
            _spec: &'a RunSpec,
            _workdir: &'a Path,
        ) -> BoxFuture<'a, Result<RunHandle>> {
            Box::pin(async { anyhow::bail!("unused in test") })
        }

        fn send<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _msg: &'a SteerMessage,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn status<'a>(&'a self, _handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
            Box::pin(async {
                Ok(RunnerStatus {
                    state: RunnerState::Gone,
                    runnable: false,
                    busy: false,
                    runtime: Some(Runtime::Antigravity),
                    workdir: None,
                    runs: Some(0),
                    reason: None,
                })
            })
        }

        fn cancel<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _reason: &'a str,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn close<'a>(&'a self, _handle: &'a RunHandle) -> BoxFuture<'a, ()> {
            Box::pin(std::future::pending())
        }

        fn collect_token_usage<'a>(
            &'a self,
            _handle: &'a RunHandle,
        ) -> BoxFuture<'a, Option<RunTokenUsage>> {
            let usage = self.usage;
            Box::pin(async move { Some(usage) })
        }

        fn poll_events<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _after_seq: u64,
        ) -> BoxFuture<'a, Result<Vec<RunEvent>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let t0: Timestamp = "2026-12-31T14:07:54Z".parse().unwrap();
    let run_id: RunId = "run-sigkill-preempt-1".parse().unwrap();
    let board: BoardSlug = "fleet-hub".parse().unwrap();
    let tid: TaskId = "fleet-hub-47".parse().unwrap();

    let blocking_runner = Arc::new(BlockingCloseAcpRunner {
        usage: RunTokenUsage {
            tokens_in: 669_847,
            cached_tokens: 524_504,
            tokens_out: 11_453,
            reasoning_tokens: 9_694,
        },
    });
    let transcript_path = crate::state::transcript_path(&home, run_id.as_str());
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(&transcript_path, "{\"event\":\"partial\"}\n").unwrap();
    let cfg = Config {
        archive: Some(crate::config::ArchiveConfig {
            enabled: true,
            ..crate::config::ArchiveConfig::default()
        }),
        ..Config::default()
    };
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0));
    daemon.runners.register(blocking_runner.clone());

    let managed = ManagedRun {
        run_id: run_id.clone(),
        board: board.clone(),
        kind: RunKind::Worker,
        task_id: Some(tid.clone()),
        tasks: vec![tid.clone()],
        runner: "acp".to_owned(),
        native_id: Some("sess-sigkill-1".to_owned()),
        agent_id: Some("antigravity:run-sigkill-preempt-1".parse().unwrap()),
        repo: None,
        project: None,
        worktree_id: None,
        worktree_path: Some(dir.path().to_path_buf()),
        branch: Some("task/fleet-hub-47".to_owned()),
        cost_units: 2,
        title: "work fleet-hub-47".to_owned(),
        started_at: t0 - TimeDelta::minutes(2),
        last_renewed_at: Some(t0 - TimeDelta::seconds(10)),
        lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
        noted: true,
        waiting_external: false,
        last_event_seq: 0,
    };
    daemon
        .db
        .upsert_local_run(&local_run_from_managed(&managed, t0))
        .unwrap();
    daemon.state.managed_runs.insert(run_id.clone(), managed);
    daemon.save_at(t0).unwrap();

    // Simulate `SIGKILL` interrupting `finalize_in_flight_acp_runs_on_stop` 50ms into
    // `runner.close()` before any network PATCH can even begin.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let aborted = tokio::time::timeout(
        Duration::from_millis(50),
        daemon.finalize_in_flight_acp_runs_on_stop(t0, deadline),
    )
    .await;
    assert!(
        aborted.is_err(),
        "expected simulated SIGKILL timeout during close()"
    );
    assert!(
        srv.bodies.lock().unwrap().is_empty(),
        "no server PATCH should have completed before simulated SIGKILL"
    );
    assert!(
        daemon
            .db
            .list_telemetry_by_kind(TELEMETRY_KIND_TRANSCRIPT_ARCHIVE)
            .unwrap()
            .is_empty(),
        "Phase 1 write-ahead must NOT enqueue transcript archive before Phase 2 child teardown completes"
    );

    // Phase 1 write-ahead must already have persisted `pending_terminal_sync(Preempted)`,
    // `preempted_on_stop: true`, and removed the run from persisted `watch_state`.
    let row = daemon.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    assert!(
        local_run_was_preempted_on_stop(&row),
        "expected preempted_on_stop marker written ahead of close(): {row:?}"
    );
    let pending = parse_pending_terminal_sync(row.meta_json.as_deref())
        .expect("expected write-ahead pending_terminal_sync before close()");
    assert_eq!(pending.server_state, RunState::Preempted);
    assert_eq!(pending.local_state, LocalRunState::Orphaned);
    assert_eq!(
        pending.outcome,
        Some(serde_json::json!({
            "tokens_in": 669_847,
            "cached_tokens": 524_504,
            "tokens_out": 11_453,
            "reasoning_tokens": 9_694,
            "warm_cache_hit": true,
        }))
    );

    // After restart, a fresh daemon must NOT see the run in `managed_runs` (so `renew_runs`
    // never misclassifies it as `Orphaned`), and `reconcile_stale_local_runs` must replay
    // `Preempted` with the preserved partial tokens.
    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": run_id,
                "task_id": tid,
                "board": board,
                "kind": "worker",
                "origin": "managed",
                "device": "test-mac",
                "runner": "acp",
                "state": "preempted",
                "cost_units": 2,
                "created_at": t0.to_rfc3339(),
                "updated_at": t0.to_rfc3339(),
            }),
        ),
    );
    let mut reloaded = srv
        .make_daemon(&home, Config::default(), UsageSource::Server)
        .with_clock(Arc::new(move || t0 + TimeDelta::seconds(40)));
    reloaded.runners.register(blocking_runner);
    assert!(
        !reloaded.state.managed_runs.contains_key(&run_id),
        "write-ahead preemption must already have removed run from watch_state before close()"
    );
    let reconciled = reloaded
        .reconcile_stale_local_runs(t0 + TimeDelta::seconds(40))
        .await;
    assert_eq!(reconciled, 1);

    let bodies = srv.bodies.lock().unwrap().clone();
    let patch = bodies
        .iter()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_id}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected startup replay PATCH for write-ahead preempted run");
    assert_eq!(patch["state"], "preempted");
    assert_eq!(patch["outcome"]["tokens_in"], 669_847);
}

#[tokio::test]
async fn execute_claimed_run_with_deadline_cancels_stalled_spawn_before_reconcile_budget() {
    use crate::runner::{RunEvent, RunHandle, RunSpec, Runner, RunnerStatus, SteerMessage};

    struct HangingSpawnAcpRunner;

    impl Runner for HangingSpawnAcpRunner {
        fn kind(&self) -> &'static str {
            "acp"
        }

        fn spawn<'a>(
            &'a self,
            _spec: &'a RunSpec,
            _workdir: &'a Path,
        ) -> BoxFuture<'a, Result<RunHandle>> {
            Box::pin(std::future::pending())
        }

        fn send<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _msg: &'a SteerMessage,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn status<'a>(&'a self, _handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
            Box::pin(async { anyhow::bail!("unused") })
        }

        fn cancel<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _reason: &'a str,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn poll_events<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _after_seq: u64,
        ) -> BoxFuture<'a, Result<Vec<RunEvent>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let project = dir.path().join("proj");
    std::fs::create_dir_all(&project).unwrap();
    let t0: Timestamp = "2026-12-31T14:12:50Z".parse().unwrap();
    let run_id: RunId = "run-budget-cancel-1".parse().unwrap();
    let board: BoardSlug = "agent-board".parse().unwrap();

    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("GET".to_owned(), format!("/v1/boards/{board}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "slug": board,
                    "title": "agent-board",
                    "goal": "",
                    "repos": ["github.com/syz51/agent-board"],
                    "status": "active",
                    "autopilot": true,
                    "coordinator": null,
                    "home_devices": ["test-mac"],
                    "counts": {
                        "open": 1, "doing": 0, "blocked": 0, "review": 0,
                        "done": 0, "dropped": 0, "ready": 1, "ready_auto": 1,
                    },
                    "open_asks": 0,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }),
            ),
        );
        responses.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": run_id,
                    "board": board,
                    "kind": "command",
                    "origin": "managed",
                    "device": "test-mac",
                    "runner": "acp",
                    "state": "cancelled",
                    "cost_units": 2,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }),
            ),
        );
    }

    let mut cfg = Config::default();
    cfg.projects
        .insert("github.com/syz51/agent-board".to_owned(), project);
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0));
    daemon.runners.register(Arc::new(HangingSpawnAcpRunner));

    let claimed = ClaimedRun {
        run: board_proto::Run {
            id: run_id.clone(),
            task_id: None,
            board: Some(board.clone()),
            kind: RunKind::Command,
            origin: board_proto::RunOrigin::Managed,
            device: "test-mac".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: RunState::Leased,
            lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
            worktree_branch: None,
            cwd: None,
            title: Some("slow command".to_owned()),
            attach_hint: None,
            outcome: None,
            reason: None,
            cost_units: 2,
            policy_version: None,
            conflict_locks: Vec::new(),
            transcript_uri: None,
            transcript_sha256: None,
            created_at: t0,
            started_at: None,
            ended_at: None,
            updated_at: t0,
        },
        board: board.clone(),
        task_id: None,
        tasks: Vec::new(),
        score: 100.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: Vec::new(),
        repo: Some("github.com/syz51/agent-board".to_owned()),
        housekeeping_action: None,
    };

    // 5s cleanup margin + 150ms spawn window -> cancels cleanly well before reconcile_deadline.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(5_150);
    let mut merge_deferred = BTreeMap::new();
    let exec = daemon
        .execute_claimed_run_with_deadline(claimed, t0, Some(deadline), &mut merge_deferred)
        .await;
    assert!(
        exec.stop_pull_tick,
        "stalled spawn cancellation must stop claiming further runs this tick"
    );

    // Server received `cancelled` (NOT `orphaned` or left stuck in `leased`/`starting`).
    let bodies = srv.bodies.lock().unwrap().clone();
    let cancel_patch = bodies
        .iter()
        .rev()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_id}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected cancellation PATCH for stalled spawn");
    assert_eq!(cancel_patch["state"], "cancelled");

    // Local DB row is settled as `Cancelled` (never left in `Intent`/`Starting`).
    let row = daemon.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    assert_eq!(row.state, LocalRunState::Cancelled);

    // Trail Rule record written before server cancellation.
    let drops = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap();
    assert!(
        drops.contains("reconcile_budget_spawn_cancelled") && drops.contains(run_id.as_str()),
        "expected reconcile_budget_spawn_cancelled Trail Rule drop: {drops}"
    );
}

#[tokio::test]
async fn finalize_in_flight_acp_runs_on_stop_enqueues_transcript_archive_after_close_flushes() {
    use crate::runner::{RunEvent, RunHandle, RunSpec, Runner, RunnerStatus, SteerMessage};
    use std::io::Write as _;

    struct FlushingCloseAcpRunner {
        transcript_path: PathBuf,
    }

    impl Runner for FlushingCloseAcpRunner {
        fn kind(&self) -> &'static str {
            "acp"
        }

        fn spawn<'a>(
            &'a self,
            _spec: &'a RunSpec,
            _workdir: &'a Path,
        ) -> BoxFuture<'a, Result<RunHandle>> {
            Box::pin(async { anyhow::bail!("unused in test") })
        }

        fn send<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _msg: &'a SteerMessage,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn status<'a>(&'a self, _handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
            Box::pin(async {
                Ok(RunnerStatus {
                    state: RunnerState::Gone,
                    runnable: false,
                    busy: false,
                    runtime: Some(Runtime::Antigravity),
                    workdir: None,
                    runs: Some(0),
                    reason: None,
                })
            })
        }

        fn cancel<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _reason: &'a str,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn close<'a>(&'a self, _handle: &'a RunHandle) -> BoxFuture<'a, ()> {
            let path = self.transcript_path.clone();
            Box::pin(async move {
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .unwrap();
                writeln!(f, "{{\"event\":\"final_flush_during_close\"}}").unwrap();
            })
        }

        fn poll_events<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _after_seq: u64,
        ) -> BoxFuture<'a, Result<Vec<RunEvent>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let t0: Timestamp = "2026-12-31T14:08:00Z".parse().unwrap();
    let run_id: RunId = "run-stop-archive-after-close".parse().unwrap();
    let board: BoardSlug = "fleet-hub".parse().unwrap();
    let tid: TaskId = "fleet-hub-47".parse().unwrap();

    let transcript_path = crate::state::transcript_path(&home, run_id.as_str());
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(&transcript_path, "{\"event\":\"initial\"}\n").unwrap();
    let pre_close_sha = telemetry::compute_file_sha256(&transcript_path).unwrap();

    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": run_id,
                "task_id": tid,
                "board": board,
                "kind": "worker",
                "origin": "managed",
                "device": "test-mac",
                "runner": "acp",
                "state": "preempted",
                "cost_units": 2,
                "created_at": t0.to_rfc3339(),
                "updated_at": t0.to_rfc3339(),
            }),
        ),
    );

    let cfg = Config {
        archive: Some(crate::config::ArchiveConfig {
            enabled: true,
            ..crate::config::ArchiveConfig::default()
        }),
        ..Config::default()
    };
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0));
    daemon.runners.register(Arc::new(FlushingCloseAcpRunner {
        transcript_path: transcript_path.clone(),
    }));

    let managed = ManagedRun {
        run_id: run_id.clone(),
        board: board.clone(),
        kind: RunKind::Worker,
        task_id: Some(tid.clone()),
        tasks: vec![tid],
        runner: "acp".to_owned(),
        native_id: Some("sess-close-flush".to_owned()),
        agent_id: Some("antigravity:run-stop-archive-after-close".parse().unwrap()),
        repo: None,
        project: None,
        worktree_id: None,
        worktree_path: Some(dir.path().to_path_buf()),
        branch: Some("task/fleet-hub-47".to_owned()),
        cost_units: 2,
        title: "work fleet-hub-47".to_owned(),
        started_at: t0 - TimeDelta::minutes(1),
        last_renewed_at: Some(t0 - TimeDelta::seconds(10)),
        lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
        noted: true,
        waiting_external: false,
        last_event_seq: 0,
    };
    daemon
        .db
        .upsert_local_run(&local_run_from_managed(&managed, t0))
        .unwrap();
    daemon.state.managed_runs.insert(run_id.clone(), managed);
    daemon.save_at(t0).unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    daemon
        .finalize_in_flight_acp_runs_on_stop(t0, deadline)
        .await;

    let final_sha = telemetry::compute_file_sha256(&transcript_path).unwrap();
    assert_ne!(
        pre_close_sha, final_sha,
        "close() must have flushed trailing transcript lines"
    );

    let queued = daemon
        .db
        .list_telemetry_by_kind(TELEMETRY_KIND_TRANSCRIPT_ARCHIVE)
        .unwrap();
    assert_eq!(queued.len(), 1, "expected one transcript archive job");
    let job: TranscriptArchiveJob = serde_json::from_str(&queued[0].payload_json).unwrap();
    assert_eq!(job.run_id, run_id);
    assert_eq!(
        job.sha256, final_sha,
        "archived transcript SHA-256 must be computed AFTER runner.close() finishes flushing"
    );
}

#[tokio::test]
async fn execute_claimed_run_with_deadline_tears_down_spawned_run_on_post_spawn_update_timeout() {
    use crate::runner::{RunEvent, RunHandle, RunSpec, Runner, RunnerStatus, SteerMessage};
    use axum::{Router, extract::State, routing::any};
    use std::sync::Mutex;

    struct RecordingSpawnAcpRunner {
        local_db: LocalDb,
        cancelled: Arc<Mutex<Vec<(String, String)>>>,
        closed: Arc<Mutex<Vec<String>>>,
        clock_now: Timestamp,
    }

    impl Runner for RecordingSpawnAcpRunner {
        fn kind(&self) -> &'static str {
            "acp"
        }

        fn spawn<'a>(
            &'a self,
            spec: &'a RunSpec,
            workdir: &'a Path,
        ) -> BoxFuture<'a, Result<RunHandle>> {
            let run_id = spec.run_id.clone();
            let workdir = workdir.to_path_buf();
            let db = self.local_db.clone();
            let now = self.clock_now;
            Box::pin(async move {
                let sid = format!("sess-{run_id}");
                // Mimic `AcpRunner::spawn()` persisting session_id + pid before returning.
                db.update_local_run_runtime(
                    &run_id,
                    LocalRunState::Running,
                    Some(&sid),
                    Some(999_991),
                    None,
                    false,
                    now,
                )?;
                Ok(RunHandle::new("acp", sid).with_workdir(workdir))
            })
        }

        fn send<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _msg: &'a SteerMessage,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn status<'a>(&'a self, _handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
            Box::pin(async { anyhow::bail!("unused") })
        }

        fn cancel<'a>(
            &'a self,
            handle: &'a RunHandle,
            reason: &'a str,
        ) -> BoxFuture<'a, Result<()>> {
            self.cancelled
                .lock()
                .unwrap()
                .push((handle.native_id.clone(), reason.to_owned()));
            Box::pin(async { Ok(()) })
        }

        fn close<'a>(&'a self, handle: &'a RunHandle) -> BoxFuture<'a, ()> {
            self.closed.lock().unwrap().push(handle.native_id.clone());
            Box::pin(async {})
        }

        fn poll_events<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _after_seq: u64,
        ) -> BoxFuture<'a, Result<Vec<RunEvent>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    #[derive(Clone)]
    struct StallRunningState {
        board: BoardSlug,
        task_id: TaskId,
        run_id: RunId,
        t0: Timestamp,
        patches: Arc<Mutex<Vec<serde_json::Value>>>,
    }

    async fn handler(
        State(st): State<StallRunningState>,
        req: axum::extract::Request,
    ) -> (StatusCode, axum::Json<serde_json::Value>) {
        let method = req.method().as_str().to_owned();
        let path = req.uri().path().to_owned();
        let bytes = axum::body::to_bytes(req.into_body(), 1024 * 1024)
            .await
            .unwrap_or_default();
        let body: serde_json::Value =
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        let t0 = st.t0.to_rfc3339();

        if method == "GET" && path == format!("/v1/boards/{}", st.board) {
            return (
                StatusCode::OK,
                axum::Json(serde_json::json!({
                    "slug": st.board,
                    "title": "agent-board",
                    "goal": "",
                    "repos": ["github.com/syz51/agent-board"],
                    "status": "active",
                    "autopilot": true,
                    "coordinator": null,
                    "home_devices": ["test-mac"],
                    "counts": {
                        "open": 1, "doing": 0, "blocked": 0, "review": 0,
                        "done": 0, "dropped": 0, "ready": 1, "ready_auto": 1,
                    },
                    "open_asks": 0,
                    "created_at": t0,
                    "updated_at": t0,
                })),
            );
        }
        if method == "GET" && path == format!("/v1/tasks/{}", st.task_id) {
            return (
                StatusCode::OK,
                axum::Json(serde_json::json!({
                    "task": {
                        "id": st.task_id,
                        "board": st.board,
                        "parent": null,
                        "title": "Worker task with stalled running patch",
                        "body": "Body",
                        "acceptance": "Tests pass",
                        "status": "open",
                        "priority": "p2",
                        "rank": 0,
                        "blocked_reason": null,
                        "owner": null,
                        "owner_stale": false,
                        "blockers": [],
                        "ready": true,
                        "auto": true,
                        "created_by": "dispatch:test-mac",
                        "version": 1,
                        "repo": "github.com/syz51/agent-board",
                        "created_at": t0,
                        "updated_at": t0,
                    },
                    "notes": [],
                    "evidence": [],
                    "blocks": [],
                    "children": [],
                    "asks": [],
                    "history": [],
                })),
            );
        }
        if method == "PATCH" && path == format!("/v1/runs/{}", st.run_id) {
            st.patches.lock().unwrap().push(body.clone());
            let target_state = body["state"].as_str().unwrap_or("");
            if target_state == "running" {
                // Stall `update_run(Running)` past `spawn_budget` AFTER `runner.spawn()` succeeded.
                std::future::pending::<()>().await;
            }
            return (
                StatusCode::OK,
                axum::Json(serde_json::json!({
                    "id": st.run_id,
                    "task_id": st.task_id,
                    "board": st.board,
                    "kind": "worker",
                    "origin": "managed",
                    "device": "test-mac",
                    "runner": "acp",
                    "state": target_state,
                    "cost_units": 2,
                    "created_at": t0,
                    "updated_at": t0,
                })),
            );
        }
        (
            StatusCode::NOT_FOUND,
            axum::Json(serde_json::json!({ "code": "not_found", "message": path })),
        )
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let project = dir.path().join("repo");
    std::fs::create_dir_all(&project).unwrap();
    for args in [
        &["init", "-b", "main"][..],
        &["config", "user.email", "test@example.com"],
        &["config", "user.name", "Test"],
    ] {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(&project)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }
    std::fs::write(project.join("README.md"), "hello\n").unwrap();
    for args in [&["add", "README.md"][..], &["commit", "-m", "init"]] {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(&project)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    let t0: Timestamp = "2026-12-31T14:20:00Z".parse().unwrap();
    let run_id: RunId = "run-post-spawn-timeout-1".parse().unwrap();
    let board: BoardSlug = "agent-board".parse().unwrap();
    let task_id: TaskId = "agent-board-999".parse().unwrap();
    let patches = Arc::new(Mutex::new(Vec::new()));
    let state = StallRunningState {
        board: board.clone(),
        task_id: task_id.clone(),
        run_id: run_id.clone(),
        t0,
        patches: Arc::clone(&patches),
    };
    let app = Router::new()
        .route("/{*path}", any(handler))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut cfg = Config {
        server: Some(format!("http://{addr}")),
        device: Some("test-mac".parse().unwrap()),
        ..Config::default()
    };
    cfg.projects
        .insert("github.com/syz51/agent-board".to_owned(), project);
    let client = Client::new(
        &format!("http://{addr}"),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None)).with_clock(Arc::new(move || t0));
    let cancelled = Arc::new(Mutex::new(Vec::new()));
    let closed = Arc::new(Mutex::new(Vec::new()));
    daemon.runners.register(Arc::new(RecordingSpawnAcpRunner {
        local_db: daemon.db.clone(),
        cancelled: Arc::clone(&cancelled),
        closed: Arc::clone(&closed),
        clock_now: t0,
    }));

    let claimed = ClaimedRun {
        run: board_proto::Run {
            id: run_id.clone(),
            task_id: Some(task_id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: board_proto::RunOrigin::Managed,
            device: "test-mac".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: RunState::Leased,
            lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
            worktree_branch: None,
            cwd: None,
            title: Some("work agent-board-999".to_owned()),
            attach_hint: None,
            outcome: None,
            reason: None,
            cost_units: 2,
            policy_version: None,
            conflict_locks: Vec::new(),
            transcript_uri: None,
            transcript_sha256: None,
            created_at: t0,
            started_at: None,
            ended_at: None,
            updated_at: t0,
        },
        board: board.clone(),
        task_id: Some(task_id),
        tasks: Vec::new(),
        score: 100.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: Vec::new(),
        repo: Some("github.com/syz51/agent-board".to_owned()),
        housekeeping_action: None,
    };

    // 5s cleanup margin + 2s window: plenty of room for git worktree add + runner.spawn(), then
    // hits timeout while `PATCH state=running` is stalled.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(7_000);
    let mut merge_deferred = BTreeMap::new();
    let exec = daemon
        .execute_claimed_run_with_deadline(claimed, t0, Some(deadline), &mut merge_deferred)
        .await;
    server_task.abort();

    let drops_debug =
        std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap_or_default();
    assert!(exec.stop_pull_tick);
    assert!(
        !daemon.state.managed_runs.contains_key(&run_id),
        "timed-out post-spawn run must not be tracked in managed_runs"
    );

    let cancelled_calls = cancelled.lock().unwrap().clone();
    assert_eq!(
        cancelled_calls.len(),
        1,
        "runner.cancel() must be called on post-spawn timeout: cancelled={cancelled_calls:?} patches={:?} drops={drops_debug}",
        patches.lock().unwrap()
    );
    assert_eq!(cancelled_calls[0].0, format!("sess-{run_id}"));

    let closed_calls = closed.lock().unwrap().clone();
    assert_eq!(
        closed_calls,
        vec![format!("sess-{run_id}")],
        "runner.close() must be called on post-spawn timeout"
    );

    // Daemon-managed worktree created before runner.spawn() must be cleaned up.
    assert!(
        daemon.worktrees.records().unwrap().is_empty(),
        "created worktree must be cleaned up on post-spawn timeout: {:?}",
        daemon.worktrees.records().unwrap()
    );

    // Server saw `starting`, `running` (stalled), and then `cancelled`.
    let patch_states: Vec<String> = patches
        .lock()
        .unwrap()
        .iter()
        .filter_map(|p| p["state"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(
        patch_states,
        vec!["starting", "running", "cancelled"],
        "unexpected PATCH sequence: {patch_states:?}"
    );

    // Local DB row is settled Cancelled with PID/identity cleared.
    let row = daemon.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    assert_eq!(row.state, LocalRunState::Cancelled);
    assert_eq!(row.pid, None, "local_runs.pid must be cleared on timeout");
    assert_eq!(row.process_identity, None);

    // Trail Rule drop records the post-spawn cancellation and session id.
    let drops = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap();
    assert!(
        drops.contains("reconcile_budget_spawn_cancelled")
            && drops.contains(&format!("sess-{run_id}")),
        "expected post-spawn Trail Rule drop: {drops}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn execute_claimed_run_with_deadline_terminates_detached_pgid_on_mid_handshake_drop() {
    use crate::runner::{RunEvent, RunHandle, RunSpec, Runner, RunnerStatus, SteerMessage};
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    };
    use tokio::sync::Notify;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    struct ResumeClockOnDrop;
    impl Drop for ResumeClockOnDrop {
        fn drop(&mut self) {
            tokio::time::resume();
        }
    }

    struct MidHandshakeDropRunner {
        local_db: LocalDb,
        clock_now: Timestamp,
        child_slot: Arc<Mutex<Option<std::process::Child>>>,
        spawn_persisted: Arc<Notify>,
        spawn_dropped: Arc<AtomicBool>,
    }

    impl Runner for MidHandshakeDropRunner {
        fn kind(&self) -> &'static str {
            "acp"
        }

        fn spawn<'a>(
            &'a self,
            spec: &'a RunSpec,
            _workdir: &'a Path,
        ) -> BoxFuture<'a, Result<RunHandle>> {
            let run_id = spec.run_id.clone();
            let db = self.local_db.clone();
            let now = self.clock_now;
            let child_slot = Arc::clone(&self.child_slot);
            let spawn_persisted = Arc::clone(&self.spawn_persisted);
            let spawn_dropped = Arc::clone(&self.spawn_dropped);
            Box::pin(async move {
                use std::os::unix::process::CommandExt as _;
                let _drop_flag = DropFlag(spawn_dropped);
                // Spawn `sleep` directly (without `/bin/sh -c`) so `capture_process_identity`
                // cannot race with the shell `exec`ing into a different binary name.
                let child = std::process::Command::new("/bin/sleep")
                    .arg("60")
                    .process_group(0)
                    .spawn()
                    .unwrap();
                let pid = child.id();
                *child_slot.lock().unwrap() = Some(child);
                let identity = crate::process_identity::capture_process_identity(pid);
                db.update_local_run_runtime(
                    &run_id,
                    LocalRunState::Running,
                    Some("sess-mid-handshake"),
                    Some(pid),
                    identity.as_ref(),
                    false,
                    now,
                )?;
                spawn_persisted.notify_one();
                // Hang after `persist_spawn_in_db` (simulating stalled `send_session_prompt`).
                std::future::pending::<Result<RunHandle>>().await
            })
        }

        fn send<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _msg: &'a SteerMessage,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn status<'a>(&'a self, _handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
            Box::pin(async { anyhow::bail!("unused") })
        }

        fn cancel<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _reason: &'a str,
        ) -> BoxFuture<'a, Result<()>> {
            // Simulate cancel failing so timeout cleanup must fall back to
            // `terminate_detached_process_group`.
            Box::pin(async { anyhow::bail!("cancel unavailable mid-handshake") })
        }

        fn poll_events<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _after_seq: u64,
        ) -> BoxFuture<'a, Result<Vec<RunEvent>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let project = dir.path().join("proj");
    std::fs::create_dir_all(&project).unwrap();
    let t0: Timestamp = "2026-12-31T14:25:00Z".parse().unwrap();
    let run_id: RunId = "run-mid-handshake-pgid-1".parse().unwrap();
    let board: BoardSlug = "agent-board".parse().unwrap();

    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("GET".to_owned(), format!("/v1/boards/{board}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "slug": board,
                    "title": "agent-board",
                    "goal": "",
                    "repos": ["github.com/syz51/agent-board"],
                    "status": "active",
                    "autopilot": true,
                    "coordinator": null,
                    "home_devices": ["test-mac"],
                    "counts": {
                        "open": 1, "doing": 0, "blocked": 0, "review": 0,
                        "done": 0, "dropped": 0, "ready": 1, "ready_auto": 1,
                    },
                    "open_asks": 0,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }),
            ),
        );
        responses.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": run_id,
                    "board": board,
                    "kind": "command",
                    "origin": "managed",
                    "device": "test-mac",
                    "runner": "acp",
                    "state": "cancelled",
                    "cost_units": 2,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }),
            ),
        );
    }

    let mut cfg = Config::default();
    cfg.projects
        .insert("github.com/syz51/agent-board".to_owned(), project);
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0));
    let child_slot = Arc::new(Mutex::new(None));
    let spawn_persisted = Arc::new(Notify::new());
    let spawn_dropped = Arc::new(AtomicBool::new(false));
    daemon.runners.register(Arc::new(MidHandshakeDropRunner {
        local_db: daemon.db.clone(),
        clock_now: t0,
        child_slot: Arc::clone(&child_slot),
        spawn_persisted: Arc::clone(&spawn_persisted),
        spawn_dropped: Arc::clone(&spawn_dropped),
    }));

    let claimed = ClaimedRun {
        run: board_proto::Run {
            id: run_id.clone(),
            task_id: None,
            board: Some(board.clone()),
            kind: RunKind::Command,
            origin: board_proto::RunOrigin::Managed,
            device: "test-mac".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: RunState::Leased,
            lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
            worktree_branch: None,
            cwd: None,
            title: Some("slow handshake command".to_owned()),
            attach_hint: None,
            outcome: None,
            reason: None,
            cost_units: 2,
            policy_version: None,
            conflict_locks: Vec::new(),
            transcript_uri: None,
            transcript_sha256: None,
            created_at: t0,
            started_at: None,
            ended_at: None,
            updated_at: t0,
        },
        board: board.clone(),
        task_id: None,
        tasks: Vec::new(),
        score: 100.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: Vec::new(),
        repo: Some("github.com/syz51/agent-board".to_owned()),
        housekeeping_action: None,
    };

    // Give pre-spawn SQLite + localhost HTTP + `/bin/sleep` spawn ample real-time headroom
    // above the 5s `SPAWN_CLEANUP_MARGIN`, then fast-forward Tokio's clock once the child PID
    // and process identity are persisted so the timeout fires deterministically under load.
    let cleanup_margin = Duration::from_secs(5);
    let spawn_headroom = Duration::from_secs(30);
    let deadline = tokio::time::Instant::now() + cleanup_margin + spawn_headroom;
    let advancer = tokio::spawn({
        let spawn_persisted = Arc::clone(&spawn_persisted);
        let spawn_dropped = Arc::clone(&spawn_dropped);
        async move {
            spawn_persisted.notified().await;
            if spawn_dropped.load(Ordering::Acquire) {
                return;
            }
            tokio::time::pause();
            let _resume = ResumeClockOnDrop;
            let remaining = deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .saturating_sub(cleanup_margin);
            tokio::time::advance(remaining + Duration::from_millis(50)).await;
            for _ in 0..20 {
                if spawn_dropped.load(Ordering::Acquire) {
                    break;
                }
                tokio::time::advance(Duration::from_millis(50)).await;
            }
        }
    });
    let mut merge_deferred = BTreeMap::new();
    let exec = daemon
        .execute_claimed_run_with_deadline(claimed, t0, Some(deadline), &mut merge_deferred)
        .await;
    advancer.abort();
    let _ = advancer.await;
    assert!(exec.stop_pull_tick);
    assert!(
        spawn_dropped.load(Ordering::Acquire),
        "mid-handshake spawn future should have been dropped by timeout"
    );

    // The detached process group spawned during handshake must already be terminated.
    let mut child = child_slot
        .lock()
        .unwrap()
        .take()
        .expect("mid-handshake child should have been spawned");
    let status = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking(move || child.wait()),
    )
    .await
    .expect("detached process group must have been killed by timeout cleanup")
    .unwrap()
    .unwrap();
    assert!(
        !status.success(),
        "detached sleep child should have exited via signal, got {status:?}"
    );

    let row = daemon.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    assert_eq!(row.state, LocalRunState::Cancelled);
    assert_eq!(row.pid, None);
    assert_eq!(row.process_identity, None);

    let bodies = srv.bodies.lock().unwrap().clone();
    let cancel_patch = bodies
        .iter()
        .rev()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_id}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected cancel PATCH after mid-handshake teardown");
    assert_eq!(cancel_patch["state"], "cancelled");
}
