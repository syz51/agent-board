use super::*;

#[test]
fn is_transient_classifies_network_and_5xx_only_not_local_parse_or_logic_errors() {
    // Transient server/proxy/transport errors.
    assert!(is_transient(&server_err(
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorCode::Internal
    )));
    assert!(is_transient(&server_err(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Internal
    )));
    assert!(is_transient(&server_err(
        StatusCode::TOO_MANY_REQUESTS,
        ErrorCode::Internal
    )));
    assert!(is_transient(&server_err(
        StatusCode::REQUEST_TIMEOUT,
        ErrorCode::Internal
    )));
    assert!(is_transient(&anyhow::Error::from(TimedOut(
        "t3 send".into()
    ))));
    assert!(is_transient(&anyhow::Error::from(
        RelayFailure::Unreachable
    )));
    assert!(is_transient(&anyhow::Error::from(RelayFailure::Slow)));
    assert!(is_transient(&anyhow::Error::from(std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        "reset"
    ))));
    assert!(is_transient(&anyhow::anyhow!(
        "server answered 502 Bad Gateway: <html>"
    )));
    assert!(is_transient(
        &server_err(StatusCode::SERVICE_UNAVAILABLE, ErrorCode::Internal).context("reading ask #1")
    ));

    // Non-transient: 4xx client errors, local JSON parse errors, logic errors, refused relay.
    assert!(!is_transient(&server_err(
        StatusCode::BAD_REQUEST,
        ErrorCode::Invalid
    )));
    assert!(!is_transient(&server_err(
        StatusCode::NOT_FOUND,
        ErrorCode::NotFound
    )));
    let json_err: anyhow::Error = serde_json::from_str::<serde_json::Value>("{bad")
        .unwrap_err()
        .into();
    assert!(!is_transient(
        &json_err.context("unexpected answer from the server")
    ));
    assert!(!is_transient(&anyhow::anyhow!("invalid task id")));
    assert!(!is_transient(&anyhow::Error::from(RelayFailure::Refused)));
    assert!(!is_transient(&anyhow::Error::from(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "corrupt"
    ))));
}

#[test]
fn is_heartbeat_unsupported_matches_json_and_plain_404_or_405() {
    assert!(is_heartbeat_unsupported(&server_err(
        StatusCode::NOT_FOUND,
        ErrorCode::NotFound
    )));
    assert!(is_heartbeat_unsupported(&server_err(
        StatusCode::METHOD_NOT_ALLOWED,
        ErrorCode::Invalid
    )));
    assert!(is_heartbeat_unsupported(&anyhow::anyhow!(
        "server answered 404 Not Found: "
    )));
    assert!(is_heartbeat_unsupported(&anyhow::anyhow!(
        "server answered 405 Method Not Allowed: "
    )));
    assert!(!is_heartbeat_unsupported(&server_err(
        StatusCode::FORBIDDEN,
        ErrorCode::Forbidden
    )));
    assert!(!is_heartbeat_unsupported(&server_err(
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorCode::Internal
    )));
}

#[test]
fn review_wait_backoff_ignores_unrelated_and_stale_events_until_target_updates_or_deadline() {
    let mut backoff = ReviewWaitBackoff::default();
    let t0: Timestamp = "2026-11-24T12:00:00Z".parse().unwrap();
    let until = t0 + REVIEW_PR_WAIT;
    let waiting_task: TaskId = "agent-board-10".parse().unwrap();
    let other_task: TaskId = "agent-board-11".parse().unwrap();

    let make_event = |event_type: EventType, task: Option<TaskId>, at: Timestamp| Event {
        seq: 1,
        at,
        board: Some("agent-board".parse().unwrap()),
        task,
        actor: "t3:worker".to_owned(),
        event_type,
        payload: serde_json::json!({}),
    };

    backoff.record(waiting_task.clone(), until, t0);
    assert!(backoff.has_active_wait(t0 + TimeDelta::seconds(5)));

    // Events on UNRELATED tasks must never clear the wait (prevents spin-claim-cancel loop).
    for kind in [
        EventType::TaskUpdated,
        EventType::NoteAdded,
        EventType::TaskDone,
        EventType::TaskClaimed,
        EventType::TaskTaken,
        EventType::TaskReleased,
    ] {
        let ev = make_event(kind, Some(other_task.clone()), t0 + TimeDelta::seconds(10));
        assert!(!backoff.on_event(&ev));
        assert!(backoff.has_active_wait(t0 + TimeDelta::seconds(10)));
    }

    // Stale/lagged SSE event on the SAME task (at <= observed_at) must not clear the wait.
    let stale_update = make_event(EventType::TaskUpdated, Some(waiting_task.clone()), t0);
    assert!(!backoff.on_event(&stale_update));
    assert!(backoff.has_active_wait(t0 + TimeDelta::seconds(15)));

    // Non-update events (like RunUpdated from our own cancel) must not clear the wait.
    let run_cancel = make_event(
        EventType::RunUpdated,
        Some(waiting_task.clone()),
        t0 + TimeDelta::seconds(16),
    );
    assert!(!backoff.on_event(&run_cancel));
    assert!(backoff.has_active_wait(t0 + TimeDelta::seconds(16)));

    // A NEWER NoteAdded on the waiting task (e.g. PR URL posted) clears it and requests reconcile.
    let pr_note = make_event(
        EventType::NoteAdded,
        Some(waiting_task.clone()),
        t0 + TimeDelta::seconds(20),
    );
    assert!(backoff.on_event(&pr_note));
    assert!(!backoff.has_active_wait(t0 + TimeDelta::seconds(20)));

    // Claiming/taking/releasing the waiting task out of review clears it immediately.
    for kind in [
        EventType::TaskClaimed,
        EventType::TaskTaken,
        EventType::TaskReleased,
    ] {
        backoff.record(waiting_task.clone(), until, t0 + TimeDelta::seconds(20));
        let ev = make_event(
            kind,
            Some(waiting_task.clone()),
            t0 + TimeDelta::seconds(25),
        );
        assert!(backoff.on_event(&ev));
        assert!(!backoff.has_active_wait(t0 + TimeDelta::seconds(25)));
    }

    // Re-record wait and verify deadline expiry clears it once `now >= until`.
    backoff.record(waiting_task.clone(), until, t0 + TimeDelta::seconds(20));
    assert!(backoff.has_active_wait(until - TimeDelta::seconds(1)));
    assert!(!backoff.has_active_wait(until));
}

#[test]
fn merge_backoff_scopes_resets_to_matching_task_and_newer_events() {
    let now: Timestamp = "2026-11-24T12:00:00Z".parse().unwrap();
    let t1: TaskId = "app-1".parse().unwrap();
    let t2: TaskId = "app-2".parse().unwrap();

    let mut backoff = MergeBackoff::default();
    backoff.record(t1.clone(), now + TimeDelta::minutes(2), now);
    assert!(backoff.has_active_wait(now));

    let make_event = |task: &TaskId, event_type: EventType, at: Timestamp| Event {
        seq: 1,
        at,
        board: Some("app".parse().unwrap()),
        actor: "t3:other".to_owned(),
        event_type,
        task: Some(task.clone()),
        payload: serde_json::json!({}),
    };

    // Unrelated events on another task must NOT clear t1's backoff (`agent-board-699`).
    assert!(!backoff.on_event(&make_event(
        &t2,
        EventType::TaskUpdated,
        now + TimeDelta::seconds(5)
    )));
    assert!(!backoff.on_event(&make_event(
        &t2,
        EventType::NoteAdded,
        now + TimeDelta::seconds(5)
    )));
    assert!(!backoff.on_event(&make_event(
        &t2,
        EventType::TaskDone,
        now + TimeDelta::seconds(5)
    )));
    assert!(backoff.has_active_wait(now + TimeDelta::seconds(10)));

    // A NoteAdded at or before observed_at on t1 does NOT clear it.
    assert!(!backoff.on_event(&make_event(&t1, EventType::NoteAdded, now)));
    assert!(backoff.has_active_wait(now + TimeDelta::seconds(10)));

    // A strictly newer NoteAdded on t1 DOES clear it.
    assert!(backoff.on_event(&make_event(
        &t1,
        EventType::NoteAdded,
        now + TimeDelta::seconds(15)
    )));
    assert!(!backoff.has_active_wait(now + TimeDelta::seconds(15)));

    // Deadline expiry clears it even without an event.
    backoff.record(t1.clone(), now + TimeDelta::minutes(2), now);
    assert!(backoff.has_active_wait(now + TimeDelta::seconds(119)));
    assert!(!backoff.has_active_wait(now + TimeDelta::minutes(2)));
}

#[test]
fn tcc_repo_backoff_exponential_schedule_filtering_expiry_and_reset() {
    let t0: Timestamp = "2026-11-26T07:06:00Z".parse().unwrap();
    let mut backoff = TccRepoBackoff::default();
    let svc_repo = "github.com/org/svc".to_owned();
    let healthy_repo = "github.com/org/healthy".to_owned();
    let svc_path = PathBuf::from("/Users/u/Documents/svc");
    let repos = vec![svc_repo.clone()];

    // Attempt 1: 5m.
    let (delay1, until1, attempts1) = backoff.next_schedule(&repos, &svc_path, t0);
    assert_eq!(delay1, TCC_REPO_BACKOFF_FIRST);
    assert_eq!(until1, t0 + TimeDelta::minutes(5));
    assert_eq!(attempts1, 1);
    backoff.record(
        &repos,
        svc_path.clone(),
        delay1,
        until1,
        attempts1,
        "Interrupted system call".to_owned(),
    );

    let projects = BTreeMap::from([
        (
            healthy_repo.clone(),
            PathBuf::from("/Users/u/Developer/healthy"),
        ),
        (svc_repo.clone(), svc_path.clone()),
        ("github.com/org/svc-alias".to_owned(), svc_path.clone()),
    ]);

    // During backoff, the affected repo AND any sibling key sharing its path are excluded;
    // the healthy sibling remains claimable.
    assert!(backoff.is_repo_backed_off(&svc_repo, t0 + TimeDelta::minutes(4)));
    assert!(!backoff.is_repo_backed_off(&healthy_repo, t0 + TimeDelta::minutes(4)));
    assert_eq!(
        backoff.filter_projects(&projects, t0 + TimeDelta::minutes(4)),
        vec![healthy_repo.clone()]
    );
    assert!(
        backoff
            .active_for(&[], &svc_path, t0 + TimeDelta::minutes(4))
            .is_some(),
        "path lookup matches even without repo key"
    );

    // Once expired at `until1`, repo and sibling alias are eligible again.
    assert!(!backoff.is_repo_backed_off(&svc_repo, until1));
    assert_eq!(
        backoff.filter_projects(&projects, until1),
        vec![
            healthy_repo.clone(),
            svc_repo.clone(),
            "github.com/org/svc-alias".to_owned(),
        ]
    );

    // Consecutive failures double up to TCC_REPO_BACKOFF_MAX (5m -> 10m -> 20m -> 30m).
    let (delay2, until2, attempts2) = backoff.next_schedule(&repos, &svc_path, until1);
    assert_eq!(delay2, TimeDelta::minutes(10));
    assert_eq!(attempts2, 2);
    backoff.record(
        &repos,
        svc_path.clone(),
        delay2,
        until2,
        attempts2,
        "eintr".into(),
    );

    let (delay3, until3, attempts3) = backoff.next_schedule(&repos, &svc_path, until2);
    assert_eq!(delay3, TimeDelta::minutes(20));
    assert_eq!(attempts3, 3);
    backoff.record(
        &repos,
        svc_path.clone(),
        delay3,
        until3,
        attempts3,
        "eintr".into(),
    );

    let (delay4, until4, attempts4) = backoff.next_schedule(&repos, &svc_path, until3);
    assert_eq!(delay4, TCC_REPO_BACKOFF_MAX);
    assert_eq!(attempts4, 4);
    backoff.record(
        &repos,
        svc_path.clone(),
        delay4,
        until4,
        attempts4,
        "eintr".into(),
    );

    // Long after expiry (>= until + MAX), schedule resets cleanly to attempt 1.
    let later = until4 + TCC_REPO_BACKOFF_MAX;
    let (delay_reset, _, attempts_reset) = backoff.next_schedule(&repos, &svc_path, later);
    assert_eq!(delay_reset, TCC_REPO_BACKOFF_FIRST);
    assert_eq!(attempts_reset, 1);

    // Explicit clear_for (after a healthy git call) also resets immediately.
    backoff.clear_for(&repos, &svc_path);
    assert!(backoff.active_for(&repos, &svc_path, t0).is_none());
    let (delay_cleared, _, attempts_cleared) = backoff.next_schedule(&repos, &svc_path, t0);
    assert_eq!(delay_cleared, TCC_REPO_BACKOFF_FIRST);
    assert_eq!(attempts_cleared, 1);
}

#[tokio::test]
async fn tcc_repo_backoff_records_trail_omits_repo_from_claims_and_cancels_precheck() {
    use crate::runner::FakeRunner;

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let svc_dir = dir.path().join("Documents").join("svc");
    let healthy_dir = dir.path().join("Developer").join("healthy");
    std::fs::create_dir_all(&svc_dir).unwrap();
    std::fs::create_dir_all(&healthy_dir).unwrap();
    let t0: Timestamp = "2026-11-26T07:06:00Z".parse().unwrap();

    let board_slug: BoardSlug = "svc".parse().unwrap();
    let task_id: TaskId = "svc-1".parse().unwrap();
    let run_id: RunId = "run-tcc-1".parse().unwrap();
    let svc_repo = "github.com/org/svc".to_owned();
    let healthy_repo = "github.com/org/healthy".to_owned();

    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Service",
        "goal": "",
        "repos": [svc_repo],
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
        ("GET".to_owned(), "/v1/boards".to_owned()),
        (StatusCode::OK, serde_json::json!([board_json])),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({ "claimed": [], "holds_summary": [] }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/devices/test-dev/wakes".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), format!("/v1/tasks/{task_id}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "task": {
                    "id": task_id,
                    "board": board_slug,
                    "parent": null,
                    "title": "Fix service",
                    "body": "",
                    "acceptance": "",
                    "priority": "p2",
                    "status": "open",
                    "blocked_reason": null,
                    "owner": null,
                    "owner_stale": false,
                    "blockers": [],
                    "ready": true,
                    "auto": true,
                    "repo": svc_repo,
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
    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": run_id,
                "board": board_slug,
                "kind": "worker",
                "origin": "managed",
                "runner": "acp",
                "state": "cancelled",
                "cost_units": 2,
                "created_at": t0.to_rfc3339(),
                "updated_at": t0.to_rfc3339(),
            }),
        ),
    );

    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects.insert(svc_repo.clone(), svc_dir.clone());
    cfg.projects
        .insert(healthy_repo.clone(), healthy_dir.clone());

    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_runner(FakeRunner::new("acp"));

    // Initially both repos are advertised in heartbeats.
    assert_eq!(
        daemon.build_heartbeat_at(t0).repos,
        vec![healthy_repo.clone(), svc_repo.clone()]
    );

    // Record a macOS TCC privacy refusal on `svc_repo`.
    let detail = format!(
        "git rev-parse failed in {}: fatal: Unable to read current working directory: \
         Interrupted system call{}",
        svc_dir.display(),
        crate::worktree::PRIVACY_HINT
    );
    let (until, trail_path) = daemon.record_tcc_repo_backoff(
        &board_slug,
        Some(&task_id),
        Some(&run_id),
        std::slice::from_ref(&svc_repo),
        &svc_dir,
        &detail,
        t0,
    );
    assert_eq!(until, t0 + TCC_REPO_BACKOFF_FIRST);
    let trail_path = trail_path.expect("Trail Rule record written");
    assert!(trail_path.exists());
    let trail_text = std::fs::read_to_string(&trail_path).unwrap();
    let entry: serde_json::Value = serde_json::from_str(trail_text.trim()).unwrap();
    assert_eq!(entry["kind"], "tcc_repo_backoff");
    assert_eq!(entry["board"], "svc");
    assert_eq!(entry["task"], "svc-1");
    assert_eq!(entry["subject"]["backoff_secs"], 300);
    assert_eq!(entry["subject"]["attempts"], 1);
    assert_eq!(entry["subject"]["repos"], serde_json::json!([svc_repo]));
    assert!(
        entry["cause"]
            .as_str()
            .unwrap()
            .contains("Privacy & Security > Files and Folders")
    );

    // Heartbeat and pull-claim omit the backed-off repo while keeping the healthy one.
    let t1 = t0 + TimeDelta::minutes(1);
    assert_eq!(
        daemon.build_heartbeat_at(t1).repos,
        vec![healthy_repo.clone()]
    );
    daemon.reconcile(t1).await.unwrap();
    let claim_bodies: Vec<serde_json::Value> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(claim_bodies.len(), 1);
    assert_eq!(claim_bodies[0]["repos"], serde_json::json!([healthy_repo]));

    // Pre-check in `spawn_claimed_llm_run` immediately cancels any run for a backed-off
    // repo/path without running git and requests stopping the pull tick.
    let claimed = ClaimedRun {
        run: board_proto::Run {
            id: run_id.clone(),
            board: Some(board_slug.clone()),
            task_id: Some(task_id.clone()),
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind: RunKind::Worker,
            origin: board_proto::RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: RunState::Leased,
            cost_units: 2,
            policy_version: None,
            title: Some("svc-1 Fix service".to_owned()),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            reason: None,
            conflict_locks: vec![],
            outcome: None,
            lease_expires_at: Some(t1 + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: t1,
            updated_at: t1,
        },
        board: board_slug.clone(),
        task_id: Some(task_id.clone()),
        tasks: vec![],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };
    let mut merge_deferred = BTreeMap::new();
    let exec = daemon
        .execute_claimed_run(claimed, t1, &mut merge_deferred)
        .await;
    assert!(exec.stop_pull_tick);
    let patches: Vec<serde_json::Value> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_id}"))
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(patches.len(), 1);
    assert_eq!(patches[0]["state"], "cancelled");
    assert!(
        patches[0]["reason"]
            .as_str()
            .unwrap()
            .contains("macOS TCC privacy refusal")
    );
    // Pre-check cancellation must also record a Trail Rule entry before cancelling.
    let trail_lines: Vec<serde_json::Value> = std::fs::read_to_string(&trail_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        trail_lines
            .iter()
            .any(|v| v["kind"] == "tcc_repo_backoff_cancelled"
                && v["subject"]["run_id"] == run_id.as_str()),
        "expected tcc_repo_backoff_cancelled trail record: {trail_lines:?}"
    );

    // A sibling `[projects]` key pointing to the same TCC-refused checkout path must also
    // be omitted from heartbeats and dispatch/claim.
    let alias_repo = "github.com/org/svc-alias".to_owned();
    daemon
        .ctx
        .config
        .projects
        .insert(alias_repo.clone(), svc_dir.clone());
    assert_eq!(
        daemon.build_heartbeat_at(t1).repos,
        vec![healthy_repo.clone()]
    );
    daemon.ctx.config.projects.remove(&alias_repo);

    // Single-repo device where ALL configured repos are backed off (and no healthy
    // `[board_projects]` exists) must withhold repo-requiring kinds (asking only for
    // `housekeeping`) so an empty `req.repos` cannot fall back to stale `device.repos`.
    daemon.ctx.config.projects.remove(&healthy_repo);
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t1).await.unwrap();
    let single_repo_claims: Vec<serde_json::Value> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(single_repo_claims.len(), 1);
    assert!(
        single_repo_claims[0]
            .get("repos")
            .is_none_or(|v| v == &serde_json::json!([])),
        "backed-off repo must be omitted from dispatch/claim: {:?}",
        single_repo_claims[0]
    );
    assert_eq!(
        single_repo_claims[0]["supported_kinds"],
        serde_json::json!(["housekeeping"])
    );

    // If a healthy `[board_projects]` board exists alongside the backed-off `[projects]`
    // repo, LLM kinds stay enabled so the healthy `[board_projects]` board is not starved.
    let feedback_slug: BoardSlug = "board-feedback".parse().unwrap();
    daemon
        .ctx
        .config
        .board_projects
        .insert(feedback_slug.clone(), healthy_dir.clone());
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t1).await.unwrap();
    let board_proj_claims: Vec<serde_json::Value> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(board_proj_claims.len(), 1);
    assert!(
        board_proj_claims[0]["supported_kinds"]
            .as_array()
            .unwrap()
            .iter()
            .any(|k| k == "triage"),
        "healthy [board_projects] must not be starved: {:?}",
        board_proj_claims[0]
    );
    daemon.ctx.config.board_projects.remove(&feedback_slug);

    // Editing `[projects]` in config.toml and calling `reload_config()` clears the backoff.
    let moved_dir = dir.path().join("Developer").join("svc");
    std::fs::create_dir_all(&moved_dir).unwrap();
    std::fs::create_dir_all(home.root()).unwrap();
    std::fs::write(
        home.config_path(),
        format!(
            "dispatch_mode = \"pull\"\n[projects]\n\"{svc_repo}\" = \"{}\"\n",
            moved_dir.display()
        ),
    )
    .unwrap();
    daemon.reload_config();
    assert_eq!(daemon.build_heartbeat_at(t1).repos, vec![svc_repo]);
}

#[test]
fn llm_spawn_backoff_exponential_schedule_and_older_server_hold_clear() {
    let t0 = chrono::DateTime::parse_from_rfc3339("2026-11-27T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let board: BoardSlug = "factory".parse().unwrap();
    let task_id: TaskId = "factory-42".parse().unwrap();
    let claimed = ClaimedRun {
        run: board_proto::Run {
            id: "run-000000000001".parse().unwrap(),
            task_id: Some(task_id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: board_proto::RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "t3".to_owned(),
            agent_id: None,
            state: RunState::Leased,
            lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
            worktree_branch: None,
            cwd: None,
            title: Some("review factory-42".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            outcome: None,
            transcript_uri: None,
            transcript_sha256: None,
            reason: None,
            conflict_locks: Vec::new(),
            created_at: t0,
            started_at: None,
            ended_at: None,
            updated_at: t0,
        },
        board: board.clone(),
        task_id: Some(task_id.clone()),
        tasks: vec![task_id.clone()],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: Vec::new(),
        housekeeping_action: None,
        repo: None,
    };
    let stamp = Some((t0, 10));
    let mut backoff = LlmSpawnBackoff::default();

    // Exponential schedule: 30s -> 60s -> 120s -> 300s -> 300s.
    let (d1, u1, a1) = backoff.record_failure(&claimed, stamp, t0);
    assert_eq!((d1.num_seconds(), a1), (30, 1));
    assert!(
        !backoff.is_kind_held(RunKind::Review, t0),
        "kind hold stays off against servers with server-side backoff"
    );
    // Older server re-offers the unchanged task inside backoff -> engages kind hold.
    assert_eq!(
        backoff.duplicate_in_backoff(&claimed, stamp, t0 + TimeDelta::seconds(5)),
        Some((u1, 1))
    );
    assert!(backoff.is_kind_held(RunKind::Review, t0 + TimeDelta::seconds(5)));
    assert!(!backoff.is_kind_held(RunKind::Review, u1));

    // 2nd, 3rd, 4th, 5th failures scale 60s -> 120s -> 300s -> 300s.
    let (d2, u2, a2) = backoff.record_failure(&claimed, stamp, u1);
    assert_eq!((d2.num_seconds(), a2), (60, 2));
    let (d3, u3, a3) = backoff.record_failure(&claimed, stamp, u2);
    assert_eq!((d3.num_seconds(), a3), (120, 3));
    let (d4, u4, a4) = backoff.record_failure(&claimed, stamp, u3);
    assert_eq!((d4.num_seconds(), a4), (300, 4));
    let (d5, _u5, a5) = backoff.record_failure(&claimed, stamp, u4);
    assert_eq!((d5.num_seconds(), a5), (300, 5));

    // Engage kind hold, then verify a newer NoteAdded event clears it and wakes reconcile.
    assert!(
        backoff
            .duplicate_in_backoff(&claimed, stamp, u4 + TimeDelta::seconds(1))
            .is_some()
    );
    assert!(backoff.is_kind_held(RunKind::Review, u4 + TimeDelta::seconds(1)));
    let note_ev = Event {
        seq: 99,
        at: u4 + TimeDelta::seconds(2),
        board: Some(board),
        actor: "t3:worker".to_owned(),
        event_type: EventType::NoteAdded,
        task: Some(task_id),
        payload: serde_json::json!({}),
    };
    assert!(backoff.on_event(&note_ev));
    assert!(!backoff.is_kind_held(RunKind::Review, u4 + TimeDelta::seconds(2)));

    // Runner success also clears pending entries for that runner.
    let _ = backoff.record_failure(&claimed, stamp, u4 + TimeDelta::seconds(5));
    assert!(
        backoff
            .duplicate_in_backoff(&claimed, stamp, u4 + TimeDelta::seconds(6))
            .is_some()
    );
    backoff.clear_runner("t3");
    assert!(!backoff.is_kind_held(RunKind::Review, u4 + TimeDelta::seconds(6)));
}

#[test]
fn runner_auth_backoff_exponential_schedule_expiry_and_reset() {
    assert!(is_runner_auth_error(
        "ACP session/new returned error -32000: Authentication required"
    ));
    assert!(is_runner_auth_error(
        "ACP initialize returned auth_required"
    ));
    assert!(is_runner_auth_error("not authenticated: please sign in"));
    assert!(!is_runner_auth_error(
        "ACP session/new returned error -32603: internal error"
    ));
    assert!(!is_runner_auth_error("connection refused"));

    let t0: Timestamp = "2026-11-27T11:51:00Z".parse().unwrap();
    let mut backoff = RunnerAuthBackoff::default();

    // Attempt 1: 60s.
    let (d1, u1, a1) = backoff.next_schedule("acp", t0);
    assert_eq!(
        (d1, u1, a1),
        (TimeDelta::seconds(60), t0 + TimeDelta::seconds(60), 1)
    );
    backoff.record(
        "acp".into(),
        d1,
        u1,
        a1,
        "-32000: Authentication required".into(),
    );
    assert!(backoff.is_backed_off("acp", t0 + TimeDelta::seconds(59)));
    assert!(!backoff.is_backed_off("t3", t0 + TimeDelta::seconds(59)));
    assert!(!backoff.is_backed_off("acp", u1));

    // Attempt 2: 120s.
    let (d2, u2, a2) = backoff.next_schedule("acp", u1);
    assert_eq!(
        (d2, u2, a2),
        (TimeDelta::seconds(120), u1 + TimeDelta::seconds(120), 2)
    );
    backoff.record("acp".into(), d2, u2, a2, "auth_required".into());

    // Attempt 3: 300s; attempt 4 stays capped at 300s.
    let (d3, u3, a3) = backoff.next_schedule("acp", u2);
    assert_eq!(
        (d3, u3, a3),
        (TimeDelta::seconds(300), u2 + TimeDelta::seconds(300), 3)
    );
    backoff.record("acp".into(), d3, u3, a3, "auth_required".into());

    let (d4, u4, a4) = backoff.next_schedule("acp", u3);
    assert_eq!(
        (d4, u4, a4),
        (TimeDelta::seconds(300), u3 + TimeDelta::seconds(300), 4)
    );
    backoff.record("acp".into(), d4, u4, a4, "auth_required".into());

    // Streak resets after RUNNER_AUTH_BACKOFF_STREAK_RESET past expiry.
    let later = u4 + RUNNER_AUTH_BACKOFF_STREAK_RESET;
    let (d_reset, _, a_reset) = backoff.next_schedule("acp", later);
    assert_eq!((d_reset, a_reset), (RUNNER_AUTH_BACKOFF_FIRST, 1));

    // Explicit clear (after a successful spawn) resets immediately.
    assert!(backoff.clear_for("acp"));
    assert!(!backoff.clear_for("acp"));
    let (d_cleared, _, a_cleared) = backoff.next_schedule("acp", u4);
    assert_eq!((d_cleared, a_cleared), (RUNNER_AUTH_BACKOFF_FIRST, 1));
}

#[tokio::test]
async fn runner_auth_backoff_omits_acp_device_wide_until_expiry_and_clears_on_success() {
    use crate::runner::FakeRunner;

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    let t0: Timestamp = "2026-11-27T11:51:00Z".parse().unwrap();

    let board_slug: BoardSlug = "factory".parse().unwrap();
    let repo_key = "github.com/org/factory".to_owned();
    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Factory",
        "goal": "",
        "repos": [repo_key],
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
    });
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/boards".to_owned()),
        (StatusCode::OK, serde_json::json!([board_json])),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/tasks".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({ "claimed": [], "holds_summary": [] }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/devices/test-mac/wakes".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        (
            "PUT".to_owned(),
            "/v1/devices/test-mac/heartbeat".to_owned(),
        ),
        (StatusCode::OK, serde_json::json!({})),
    );

    let make_claimed = |id: &str, at: Timestamp| -> ClaimedRun {
        let run_id: RunId = id.parse().unwrap();
        ClaimedRun {
            run: board_proto::Run {
                id: run_id,
                board: Some(board_slug.clone()),
                task_id: None,
                agent_id: None,
                device: "test-mac".parse().unwrap(),
                kind: RunKind::Triage,
                origin: board_proto::RunOrigin::Managed,
                runner: "acp".to_owned(),
                state: RunState::Leased,
                cost_units: 1,
                policy_version: None,
                title: Some("triage factory".to_owned()),
                worktree_branch: None,
                cwd: None,
                attach_hint: None,
                transcript_uri: None,
                transcript_sha256: None,
                reason: None,
                conflict_locks: vec![],
                outcome: None,
                lease_expires_at: Some(at + TimeDelta::minutes(3)),
                started_at: None,
                ended_at: None,
                created_at: at,
                updated_at: at,
            },
            board: board_slug.clone(),
            task_id: None,
            tasks: vec![],
            score: 1.0,
            score_breakdown: board_proto::ScoreBreakdown::default(),
            conflict_keys: vec![],
            housekeeping_action: None,
            repo: None,
        }
    };

    for id in [
        "run-acp-auth-1",
        "run-acp-auth-2",
        "run-acp-auth-3",
        "run-acp-auth-4",
    ] {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": id,
                    "board": board_slug,
                    "device": "test-mac",
                    "kind": "triage",
                    "origin": "managed",
                    "runner": "acp",
                    "state": "running",
                    "cost_units": 1,
                    "lease_expires_at": (t0 + TimeDelta::minutes(10)).to_rfc3339(),
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }),
            ),
        );
    }

    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects.insert(repo_key.clone(), repo_dir.clone());

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    fake_acp.set_fail_spawn(Some(
        "ACP session/new returned error -32000: Authentication required",
    ));
    let fake_t3 = Arc::new(FakeRunner::new("t3"));

    let mut daemon = srv.make_daemon_with_t3(&home, cfg, UsageSource::Server, NoopT3);
    daemon.runners = RunnerRegistry::new()
        .with_runner(Arc::clone(&fake_t3) as Arc<dyn Runner>)
        .with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);
    daemon.boards.insert(
        board_slug.clone(),
        serde_json::from_value(board_json.clone()).unwrap(),
    );

    // Initially both `acp` and `t3` are advertised in heartbeats.
    let initial_runners = daemon.build_heartbeat_at(t0).runners;
    assert!(initial_runners.contains(&"acp".to_owned()));
    assert!(initial_runners.contains(&"t3".to_owned()));

    // 1. ACP spawn fails with `-32000: Authentication required` -> backs off `acp` device-wide
    //    for 60s and writes a Trail Rule record.
    let mut merge_deferred = BTreeMap::new();
    let exec = daemon
        .execute_claimed_run(make_claimed("run-acp-auth-1", t0), t0, &mut merge_deferred)
        .await;
    assert!(exec.runner_auth_backed_off);

    let trail_path = home.state_dir().join("daemon-drops.jsonl");
    let trail_lines: Vec<serde_json::Value> = std::fs::read_to_string(&trail_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        trail_lines
            .iter()
            .any(|v| v["kind"] == "runner_auth_backoff"
                && v["subject"]["runner"] == "acp"
                && v["subject"]["backoff_secs"] == 60
                && v["subject"]["attempts"] == 1),
        "expected runner_auth_backoff trail record: {trail_lines:?}"
    );

    // 2. During the 60s backoff window, heartbeats and `dispatch/claim` omit `acp` while
    //    keeping `t3` and `deterministic` so other tasks' ACP runs go to healthy peers.
    let t1 = t0 + TimeDelta::seconds(20);
    let hb_runners = daemon.build_heartbeat_at(t1).runners;
    assert!(
        !hb_runners.contains(&"acp".to_owned()),
        "acp should be omitted: {hb_runners:?}"
    );
    assert!(hb_runners.contains(&"t3".to_owned()));

    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t1).await.unwrap();
    let claim_bodies: Vec<serde_json::Value> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(claim_bodies.len(), 1);
    let claimed_runners: Vec<&str> = claim_bodies[0]["runners"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(serde_json::Value::as_str)
        .collect();
    assert!(!claimed_runners.contains(&"acp"));
    assert!(claimed_runners.contains(&"t3"));
    assert!(claimed_runners.contains(&"deterministic"));
    assert_eq!(
        claim_bodies[0]["supported_kinds"],
        serde_json::json!(["worker", "command", "merge", "housekeeping"]),
        "single-shot judge kinds must be withheld while acp is auth-backed-off"
    );

    // 3. Pre-check cancels any `acp` run handed to `execute_claimed_run` during backoff
    //    without invoking `runner.spawn`.
    let exec_precheck = daemon
        .execute_claimed_run(make_claimed("run-acp-auth-2", t1), t1, &mut merge_deferred)
        .await;
    assert!(exec_precheck.stop_pull_tick);
    let precheck_patches: Vec<serde_json::Value> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "PATCH" && p == "/v1/runs/run-acp-auth-2")
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(precheck_patches.len(), 1);
    assert_eq!(precheck_patches[0]["state"], "cancelled");

    // 4. On an ACP-only device (no `t3`), backing off `acp` also omits LLM kinds from
    //    `dispatch/claim` so only deterministic `merge`/`housekeeping` are requested.
    let saved_runners = daemon.runners.clone();
    daemon.runners = RunnerRegistry::new().with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t1).await.unwrap();
    let acp_only_claims: Vec<serde_json::Value> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(acp_only_claims.len(), 1);
    assert_eq!(
        acp_only_claims[0]["runners"],
        serde_json::json!(["deterministic"])
    );
    assert_eq!(
        acp_only_claims[0]["supported_kinds"],
        serde_json::json!(["merge", "housekeeping"])
    );
    daemon.runners = saved_runners;

    // 5. After expiry (t0 + 60s), `acp` is re-advertised; another auth failure escalates
    //    to 120s (attempt 2).
    let t2 = t0 + TimeDelta::seconds(60);
    assert!(
        daemon
            .build_heartbeat_at(t2)
            .runners
            .contains(&"acp".to_owned())
    );
    let exec2 = daemon
        .execute_claimed_run(make_claimed("run-acp-auth-3", t2), t2, &mut merge_deferred)
        .await;
    assert!(exec2.runner_auth_backed_off);
    assert!(
        daemon
            .runner_auth_backoffs
            .is_backed_off("acp", t2 + TimeDelta::seconds(119))
    );
    assert!(
        !daemon
            .runner_auth_backoffs
            .is_backed_off("acp", t2 + TimeDelta::seconds(120))
    );

    // 6. After the 120s backoff expires and credentials recover, a successful `acp` spawn
    //    clears the backoff streak completely.
    let t3 = t2 + TimeDelta::seconds(120);
    fake_acp.set_fail_spawn(None);
    let exec3 = daemon
        .execute_claimed_run(make_claimed("run-acp-auth-4", t3), t3, &mut merge_deferred)
        .await;
    assert!(!exec3.runner_auth_backed_off);
    assert_eq!(fake_acp.spawns().len(), 1);
    let (next_delay, _, next_attempts) = daemon
        .runner_auth_backoffs
        .next_schedule("acp", t3 + TimeDelta::seconds(5));
    assert_eq!((next_delay, next_attempts), (RUNNER_AUTH_BACKOFF_FIRST, 1));
}

#[tokio::test]
async fn acp_auth_backoff_withholds_single_shot_judges_and_preserves_non_acp_fallback() {
    use crate::runner::FakeRunner;

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    let t0: Timestamp = "2026-12-24T11:29:52Z".parse().unwrap();

    let board_slug: BoardSlug = "factory".parse().unwrap();
    let repo_key = "github.com/org/factory".to_owned();
    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Factory",
        "goal": "",
        "repos": [repo_key],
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
    });
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/boards".to_owned()),
        (StatusCode::OK, serde_json::json!([board_json])),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/tasks".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({ "claimed": [], "holds_summary": [] }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/devices/test-mac/wakes".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        (
            "PUT".to_owned(),
            "/v1/devices/test-mac/heartbeat".to_owned(),
        ),
        (StatusCode::OK, serde_json::json!({})),
    );

    let all_expected_kinds = serde_json::json!([
        "worker",
        "review",
        "verdict",
        "triage",
        "goal",
        "curate",
        "command",
        "merge",
        "housekeeping",
    ]);
    let non_judge_kinds = serde_json::json!(["worker", "command", "merge", "housekeeping"]);

    let last_claim = || -> serde_json::Value {
        let claims: Vec<serde_json::Value> = srv
            .bodies
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
            .map(|(_, _, b)| b.clone())
            .collect();
        assert_eq!(claims.len(), 1, "expected 1 dispatch/claim: {claims:?}");
        claims.into_iter().next().unwrap()
    };
    let trail_path = home.state_dir().join("daemon-drops.jsonl");
    let withhold_trails = || -> Vec<serde_json::Value> {
        std::fs::read_to_string(&trail_path)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .filter(|v| v["kind"] == "acp_auth_backoff_judges_withheld")
            .collect()
    };

    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects.insert(repo_key.clone(), repo_dir.clone());

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let fake_t3 = Arc::new(FakeRunner::new("t3"));
    let mut daemon = srv.make_daemon_with_t3(&home, cfg.clone(), UsageSource::Server, NoopT3);
    daemon.runners = RunnerRegistry::new()
        .with_runner(Arc::clone(&fake_t3) as Arc<dyn Runner>)
        .with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);

    // 1. Healthy dual (`t3` + `acp`) device advertises all kinds including single-shot judges.
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t0).await.unwrap();
    let baseline = last_claim();
    assert_eq!(baseline["supported_kinds"], all_expected_kinds);
    assert!(withhold_trails().is_empty());

    // 2. When `acp` enters `runner_auth_backoffs`, single-shot judge kinds (`review`,
    //    `verdict`, `triage`, `goal`, `curate`) are withheld while `worker`, `command`,
    //    `merge`, and `housekeeping` stay advertised on `t3` / `deterministic`.
    let _ = daemon.record_runner_auth_backoff(
        &board_slug,
        None,
        None,
        "acp",
        "-32000: Authentication required",
        t0,
    );
    let t1 = t0 + TimeDelta::seconds(20);
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t1).await.unwrap();
    let during_backoff = last_claim();
    assert_eq!(
        during_backoff["runners"],
        serde_json::json!(["t3", "deterministic"])
    );
    assert_eq!(during_backoff["supported_kinds"], non_judge_kinds);

    // Trail Rule entry records the withholding with backoff and runner context.
    let trails = withhold_trails();
    assert_eq!(
        trails.len(),
        1,
        "expected 1 withhold trail entry: {trails:?}"
    );
    assert_eq!(trails[0]["subject"]["runner"], "acp");
    assert_eq!(
        trails[0]["subject"]["withheld_kinds"],
        serde_json::json!(["review", "verdict", "triage", "goal", "curate"])
    );
    assert_eq!(
        trails[0]["subject"]["available_runners"],
        serde_json::json!(["t3", "deterministic"])
    );
    assert_eq!(trails[0]["subject"]["backoff_secs"], 60);
    assert_eq!(trails[0]["subject"]["remaining_secs"], 40);
    assert_eq!(trails[0]["subject"]["attempts"], 1);
    assert_eq!(
        trails[0]["subject"]["error"],
        "-32000: Authentication required"
    );
    assert!(
        trails[0]["cause"]
            .as_str()
            .unwrap_or_default()
            .contains("healthy acp peers"),
        "cause should describe backoff/peer context: {}",
        trails[0]["cause"]
    );

    // Repeated ticks inside the same backoff window still withhold judges without
    // spamming duplicate Trail Rule entries.
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t1 + TimeDelta::seconds(10)).await.unwrap();
    let during_backoff_2 = last_claim();
    assert_eq!(during_backoff_2["supported_kinds"], non_judge_kinds);
    assert_eq!(withhold_trails().len(), 1);

    // 3. Once the 60s backoff expires, `acp` and all 5 single-shot judge kinds resume.
    let t2 = t0 + TimeDelta::seconds(60);
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t2).await.unwrap();
    let after_expiry = last_claim();
    assert!(
        after_expiry["runners"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "acp")
    );
    assert_eq!(after_expiry["supported_kinds"], all_expected_kinds);

    // 4. A fresh backoff episode (attempt 2, 120s) withholds judges again and writes a
    //    new Trail Rule entry; clearing the backoff restores judges immediately.
    let _ = daemon.record_runner_auth_backoff(
        &board_slug,
        None,
        None,
        "acp",
        "-32000: Authentication required",
        t2,
    );
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t2 + TimeDelta::seconds(5)).await.unwrap();
    let attempt2_claim = last_claim();
    assert_eq!(attempt2_claim["supported_kinds"], non_judge_kinds);
    let trails2 = withhold_trails();
    assert_eq!(
        trails2.len(),
        2,
        "expected 2nd withhold trail entry: {trails2:?}"
    );
    assert_eq!(trails2[1]["subject"]["attempts"], 2);
    assert_eq!(trails2[1]["subject"]["backoff_secs"], 120);

    daemon.clear_runner_auth_backoff("acp");
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t2 + TimeDelta::seconds(10)).await.unwrap();
    let after_clear = last_claim();
    assert!(
        after_clear["runners"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "acp")
    );
    assert_eq!(after_clear["supported_kinds"], all_expected_kinds);

    // 5. Backing off `t3` (not `acp`) on a dual device keeps single-shot judges enabled on `acp`.
    let _ = daemon.record_runner_auth_backoff(
        &board_slug,
        None,
        None,
        "t3",
        "t3 auth error",
        t2 + TimeDelta::seconds(15),
    );
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t2 + TimeDelta::seconds(20)).await.unwrap();
    let t3_backed_off_claim = last_claim();
    assert_eq!(
        t3_backed_off_claim["runners"],
        serde_json::json!(["acp", "deterministic"])
    );
    assert_eq!(t3_backed_off_claim["supported_kinds"], all_expected_kinds);
    daemon.clear_runner_auth_backoff("t3");

    // 6. A device without `acp` configured retains existing `t3` fallback for single-shot
    //    judges (both when `acp` is unregistered and when `config.runners` omits `acp`).
    let t3_only_dir = tempfile::tempdir().unwrap();
    let t3_only_home = Home::at(t3_only_dir.path().join("home"));
    let mut t3_only_daemon =
        srv.make_daemon_with_t3(&t3_only_home, cfg.clone(), UsageSource::Server, NoopT3);
    t3_only_daemon.runners =
        RunnerRegistry::new().with_runner(Arc::clone(&fake_t3) as Arc<dyn Runner>);
    srv.bodies.lock().unwrap().clear();
    t3_only_daemon.reconcile(t0).await.unwrap();
    let t3_only_claim = last_claim();
    assert_eq!(
        t3_only_claim["runners"],
        serde_json::json!(["t3", "deterministic"])
    );
    assert_eq!(t3_only_claim["supported_kinds"], all_expected_kinds);

    // Even if `acp` is registered in `runners` and has a backoff entry, explicitly
    // omitting `acp` via `config.runners = ["t3", "deterministic"]` treats the device as
    // non-ACP and retains `t3` judge fallback.
    let mut no_acp_cfg = cfg;
    no_acp_cfg.runners = vec!["t3".to_owned(), "deterministic".to_owned()];
    let mut no_acp_daemon =
        srv.make_daemon_with_t3(&t3_only_home, no_acp_cfg, UsageSource::Server, NoopT3);
    no_acp_daemon.runners = RunnerRegistry::new()
        .with_runner(Arc::clone(&fake_t3) as Arc<dyn Runner>)
        .with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);
    let _ = no_acp_daemon.record_runner_auth_backoff(
        &board_slug,
        None,
        None,
        "acp",
        "-32000: Authentication required",
        t0,
    );
    srv.bodies.lock().unwrap().clear();
    no_acp_daemon.reconcile(t1).await.unwrap();
    let no_acp_claim = last_claim();
    assert_eq!(
        no_acp_claim["runners"],
        serde_json::json!(["t3", "deterministic"])
    );
    assert_eq!(no_acp_claim["supported_kinds"], all_expected_kinds);
}

#[tokio::test]
async fn runner_auth_backoff_precheck_cancel_retries_patch_on_transient_502() {
    use crate::runner::FakeRunner;
    use board_proto::{ClaimedRun, Run, RunOrigin};

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-27T11:51:00Z".parse().unwrap();
    let board_slug: BoardSlug = "factory".parse().unwrap();
    let run_id: RunId = "run-acp-auth-502".parse().unwrap();

    let claimed = ClaimedRun {
        run: Run {
            id: run_id.clone(),
            board: Some(board_slug.clone()),
            task_id: None,
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind: RunKind::Triage,
            origin: RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: RunState::Leased,
            cost_units: 1,
            policy_version: None,
            title: Some("triage factory".to_owned()),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            reason: None,
            conflict_locks: Vec::new(),
            outcome: None,
            lease_expires_at: Some(now + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: now,
            updated_at: now,
        },
        board: board_slug.clone(),
        task_id: None,
        tasks: Vec::new(),
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: Vec::new(),
        housekeeping_action: None,
        repo: None,
    };

    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
        (
            StatusCode::BAD_GATEWAY,
            serde_json::json!({"error": "bad gateway"}),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = srv.make_daemon(&home, Config::default(), UsageSource::Server);
    daemon.runners = RunnerRegistry::new().with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);

    // Pre-seed active runner auth backoff for `acp`.
    let _ = daemon.record_runner_auth_backoff(
        &board_slug,
        None,
        None,
        "acp",
        "-32000: Authentication required",
        now,
    );

    // 1. Pre-check cancels the claimed run while server returns 502: local_runs row stays
    //    active with `pending_terminal_sync` persisted instead of being marked Cancelled.
    let mut merge_deferred = BTreeMap::new();
    let exec = daemon
        .execute_claimed_run(claimed, now + TimeDelta::seconds(5), &mut merge_deferred)
        .await;
    assert!(exec.stop_pull_tick);
    assert!(fake_acp.spawns().is_empty());

    let active = daemon.db.list_active_local_runs().unwrap();
    assert_eq!(
        active.len(),
        1,
        "pre-check cancel must stay active in local_runs after 502: {active:?}"
    );
    let row = daemon.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    let pending = parse_pending_terminal_sync(row.meta_json.as_deref())
        .expect("pending_terminal_sync should be persisted in meta_json");
    assert_eq!(pending.server_state, RunState::Cancelled);
    assert_eq!(pending.local_state, LocalRunState::Cancelled);
    assert!(
        pending
            .reason
            .as_deref()
            .unwrap_or_default()
            .contains("runner acp backed off")
    );

    // 2. While 502 persists, reconcile_stale_local_runs retries and keeps the row active.
    let still_down = daemon
        .reconcile_stale_local_runs(now + TimeDelta::seconds(15))
        .await;
    assert_eq!(still_down, 0);
    assert_eq!(daemon.db.list_active_local_runs().unwrap().len(), 1);

    // 3. Server recovers (200 OK): next reconcile_stale_local_runs finishes the cancel PATCH
    //    and marks local_runs Cancelled.
    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": run_id,
                "board": board_slug,
                "kind": "triage",
                "origin": "managed",
                "device": "test-mac",
                "runner": "acp",
                "state": "cancelled",
                "cost_units": 1,
                "created_at": now.to_rfc3339(),
                "updated_at": now.to_rfc3339(),
            }),
        ),
    );
    let recovered = daemon
        .reconcile_stale_local_runs(now + TimeDelta::seconds(25))
        .await;
    assert_eq!(recovered, 1);
    assert!(daemon.db.list_active_local_runs().unwrap().is_empty());
    assert_eq!(
        daemon
            .db
            .get_local_run(run_id.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Cancelled
    );

    let patches: Vec<_> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_id}"))
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(patches.len(), 3, "initial + 502 retry + recovered retry");
    assert_eq!(patches.last().unwrap()["state"], "cancelled");

    // 4. A settled server rejection (409 invalid_transition) marks local_runs Cancelled
    //    immediately without deferring pending_terminal_sync.
    let settled_id: RunId = "run-acp-auth-settled".parse().unwrap();
    let settled_claimed = ClaimedRun {
        run: Run {
            id: settled_id.clone(),
            board: Some(board_slug.clone()),
            task_id: None,
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind: RunKind::Triage,
            origin: RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: RunState::Leased,
            cost_units: 1,
            policy_version: None,
            title: Some("triage factory settled".to_owned()),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            reason: None,
            conflict_locks: Vec::new(),
            outcome: None,
            lease_expires_at: Some(now + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: now,
            updated_at: now,
        },
        board: board_slug.clone(),
        task_id: None,
        tasks: Vec::new(),
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: Vec::new(),
        housekeeping_action: None,
        repo: None,
    };
    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{settled_id}")),
        (
            StatusCode::CONFLICT,
            serde_json::json!({"code": "invalid_transition", "message": "already terminal"}),
        ),
    );
    let exec_settled = daemon
        .execute_claimed_run(
            settled_claimed,
            now + TimeDelta::seconds(30),
            &mut merge_deferred,
        )
        .await;
    assert!(exec_settled.stop_pull_tick);
    assert!(daemon.db.list_active_local_runs().unwrap().is_empty());
    let settled_row = daemon
        .db
        .get_local_run(settled_id.as_str())
        .unwrap()
        .unwrap();
    assert_eq!(settled_row.state, LocalRunState::Cancelled);
    assert!(parse_pending_terminal_sync(settled_row.meta_json.as_deref()).is_none());
}

#[tokio::test]
async fn transient_502_on_fail_cancel_and_renew_retries_patch_on_next_reconcile() {
    use crate::runner::{FakeRunner, RunnerStatus};
    use board_proto::{ClaimedRun, Run, RunOrigin};

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-27T12:16:52Z".parse().unwrap();
    let board: BoardSlug = "factory".parse().unwrap();
    let task_fail: TaskId = "factory-10".parse().unwrap();
    let task_cancel: TaskId = "factory-11".parse().unwrap();
    let task_renew: TaskId = "factory-12".parse().unwrap();
    let run_fail: RunId = "run-502-fail-1".parse().unwrap();
    let run_cancel: RunId = "run-502-cancel-1".parse().unwrap();
    let run_renew: RunId = "run-502-renew-1".parse().unwrap();

    let make_claimed = |run_id: &RunId, task_id: &TaskId, kind: RunKind| ClaimedRun {
        run: Run {
            id: run_id.clone(),
            task_id: Some(task_id.clone()),
            board: Some(board.clone()),
            kind,
            origin: RunOrigin::Managed,
            device: "test-mac".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: RunState::Leased,
            lease_expires_at: Some(now + TimeDelta::minutes(3)),
            worktree_branch: None,
            cwd: None,
            title: Some(format!("test {run_id}")),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            transcript_uri: None,
            transcript_sha256: None,
            reason: None,
            outcome: None,
            created_at: now,
            started_at: None,
            ended_at: None,
            updated_at: now,
            conflict_locks: Vec::new(),
        },
        board: board.clone(),
        task_id: Some(task_id.clone()),
        tasks: vec![task_id.clone()],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: Vec::new(),
        housekeeping_action: None,
        repo: None,
    };

    let run_json = |id: &RunId, state: &str| {
        serde_json::json!({
            "id": id,
            "board": board,
            "kind": "review",
            "origin": "managed",
            "device": "test-mac",
            "runner": "acp",
            "state": state,
            "cost_units": 2,
            "created_at": now.to_rfc3339(),
            "updated_at": now.to_rfc3339()
        })
    };

    // Start with 502 Bad Gateway on all three run PATCH endpoints.
    for rid in [&run_fail, &run_cancel, &run_renew] {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
            (
                StatusCode::BAD_GATEWAY,
                serde_json::json!({"error": "bad gateway"}),
            ),
        );
    }
    // `GET /v1/runs` returns empty for Pass 2 during this unit test.
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );

    let fake = Arc::new(FakeRunner::new("acp"));
    fake.set_status(
        "sess-renew-1",
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(dir.path().to_path_buf()),
            runs: Some(1),
            reason: None,
        },
    );
    fake.set_token_usage(
        "sess-renew-1",
        RunTokenUsage {
            tokens_in: 50_000,
            cached_tokens: 40_000,
            tokens_out: 1_200,
            reasoning_tokens: 300,
        },
    );

    let mut daemon = srv.make_daemon(
        &home,
        Config::default(),
        UsageSource::Antigravity {
            cli_bin: None,
            snapshots: vec![],
        },
    );
    daemon.runners.register(fake);

    // Seed active local_runs rows (as written by execute_claimed_run).
    let claimed_fail = make_claimed(&run_fail, &task_fail, RunKind::Review);
    let claimed_cancel = make_claimed(&run_cancel, &task_cancel, RunKind::Worker);
    daemon
        .db
        .upsert_local_run(&local_run_from_claimed(
            &claimed_fail,
            LocalRunState::Intent,
            now,
        ))
        .unwrap();
    daemon
        .db
        .upsert_local_run(&local_run_from_claimed(
            &claimed_cancel,
            LocalRunState::Intent,
            now,
        ))
        .unwrap();
    let managed_renew = ManagedRun {
        run_id: run_renew.clone(),
        board: board.clone(),
        kind: RunKind::Worker,
        task_id: Some(task_renew.clone()),
        tasks: vec![task_renew.clone()],
        runner: "acp".to_owned(),
        native_id: Some("sess-renew-1".to_owned()),
        agent_id: Some("antigravity:sess-renew-1".parse().unwrap()),
        repo: None,
        project: None,
        worktree_id: None,
        worktree_path: Some(dir.path().to_path_buf()),
        branch: None,
        cost_units: 2,
        title: "worker renew 502".to_owned(),
        started_at: now - TimeDelta::seconds(30),
        last_renewed_at: Some(now - TimeDelta::seconds(10)),
        lease_expires_at: Some(now + TimeDelta::minutes(2)),
        noted: false,
        waiting_external: false,
        last_event_seq: 0,
    };
    let mut renew_local = local_run_from_managed(&managed_renew, now);
    renew_local.pid = Some(42424);
    daemon.db.upsert_local_run(&renew_local).unwrap();
    daemon
        .state
        .managed_runs
        .insert(run_renew.clone(), managed_renew);

    // 1. Trigger all three terminal paths while server returns 502.
    daemon
        .fail_claimed_run(&claimed_fail, "spawn failed on 502", now)
        .await;
    daemon
        .cancel_stale_claimed_worker(
            &claimed_cancel,
            "task already claimed elsewhere",
            serde_json::json!({"run_id": run_cancel}),
            now,
        )
        .await;
    daemon.renew_runs(now).await.unwrap();

    // In-memory managed_runs is freed, and all three local_runs rows remain active
    // (retryable) with `pending_terminal_sync` persisted in `meta_json`.
    assert!(daemon.state.managed_runs.is_empty());
    let active_after_502 = daemon.db.list_active_local_runs().unwrap();
    assert_eq!(
        active_after_502.len(),
        3,
        "all 3 runs must stay non-terminal in local_runs after 502: {active_after_502:?}"
    );
    let renew_row = daemon
        .db
        .get_local_run(run_renew.as_str())
        .unwrap()
        .unwrap();
    assert_eq!(
        renew_row.pid, None,
        "pid should be cleared after runner.close"
    );
    assert!(parse_pending_terminal_sync(renew_row.meta_json.as_deref()).is_some());

    // 2. While 502 persists, reconcile_stale_local_runs retries and keeps all 3 active.
    let still_down = daemon
        .reconcile_stale_local_runs(now + TimeDelta::seconds(10))
        .await;
    assert_eq!(still_down, 0);
    assert_eq!(daemon.db.list_active_local_runs().unwrap().len(), 3);

    // 3. Server recovers (200 OK): next reconcile_stale_local_runs finishes all 3 PATCHes
    //    with their exact states, reasons, and token usage outcome, and marks local_runs terminal.
    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{run_fail}")),
            (StatusCode::OK, run_json(&run_fail, "failed")),
        );
        responses.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{run_cancel}")),
            (StatusCode::OK, run_json(&run_cancel, "cancelled")),
        );
        responses.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{run_renew}")),
            (StatusCode::OK, run_json(&run_renew, "succeeded")),
        );
    }
    let recovered = daemon
        .reconcile_stale_local_runs(now + TimeDelta::seconds(20))
        .await;
    assert_eq!(recovered, 3);
    assert!(daemon.db.list_active_local_runs().unwrap().is_empty());
    assert_eq!(
        daemon
            .db
            .get_local_run(run_fail.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Failed
    );
    assert_eq!(
        daemon
            .db
            .get_local_run(run_cancel.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Cancelled
    );
    assert_eq!(
        daemon
            .db
            .get_local_run(run_renew.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Finished
    );

    let bodies = srv.bodies.lock().unwrap();
    let fail_patches: Vec<_> = bodies
        .iter()
        .filter(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_fail}"))
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(
        fail_patches.len(),
        3,
        "initial + 502 retry + recovered retry"
    );
    assert_eq!(fail_patches.last().unwrap()["state"], "failed");
    assert_eq!(
        fail_patches.last().unwrap()["reason"],
        "spawn failed on 502"
    );

    let cancel_patches: Vec<_> = bodies
        .iter()
        .filter(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_cancel}"))
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(cancel_patches.len(), 3);
    assert_eq!(cancel_patches.last().unwrap()["state"], "cancelled");
    assert_eq!(
        cancel_patches.last().unwrap()["reason"],
        "task already claimed elsewhere"
    );

    let renew_patches: Vec<_> = bodies
        .iter()
        .filter(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_renew}"))
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(renew_patches.len(), 3);
    assert_eq!(renew_patches.last().unwrap()["state"], "succeeded");
    assert_eq!(
        renew_patches.last().unwrap()["outcome"],
        serde_json::json!({
            "tokens_in": 50_000,
            "cached_tokens": 40_000,
            "tokens_out": 1_200,
            "reasoning_tokens": 300,
            "warm_cache_hit": true,
        })
    );
}

#[test]
fn missing_project_backoff_schedule_hold_and_clear() {
    let mut backoff = MissingProjectBackoff::default();
    let t0: Timestamp = "2026-12-22T09:00:00Z".parse().unwrap();
    let board: BoardSlug = "docs-2".parse().unwrap();
    let repos = vec!["github.com/acme/docs".to_owned()];
    let gone_path = PathBuf::from("/tmp/missing-docs");

    // 1. First hold starts at MISSING_PROJECT_BACKOFF_FIRST (5m) and doubles up to 30m.
    let (d1, u1, a1) = backoff.next_schedule(&board, &repos, Some(&gone_path), t0);
    assert_eq!((d1, a1), (MISSING_PROJECT_BACKOFF_FIRST, 1));
    backoff.record(
        board.clone(),
        &repos,
        Some(gone_path.clone()),
        d1,
        u1,
        a1,
        "missing folder".into(),
    );
    assert!(backoff.is_board_held(&board, t0));
    assert!(backoff.is_repo_held(&repos[0], t0));
    assert!(backoff.is_path_held(&gone_path, t0));
    assert!(
        backoff
            .active_for(&board, &repos, Some(&gone_path), t0)
            .is_some()
    );

    // 2. After expiry, consecutive misses double: 10m -> 20m -> 30m cap.
    let (d2, u2, a2) = backoff.next_schedule(&board, &repos, Some(&gone_path), u1);
    assert_eq!((d2, a2), (TimeDelta::minutes(10), 2));
    backoff.record(
        board.clone(),
        &repos,
        Some(gone_path.clone()),
        d2,
        u2,
        a2,
        "missing folder".into(),
    );
    let (d3, u3, a3) = backoff.next_schedule(&board, &repos, Some(&gone_path), u2);
    assert_eq!((d3, a3), (TimeDelta::minutes(20), 3));
    backoff.record(
        board.clone(),
        &repos,
        Some(gone_path.clone()),
        d3,
        u3,
        a3,
        "missing folder".into(),
    );
    let (d4, _u4, a4) = backoff.next_schedule(&board, &repos, Some(&gone_path), u3);
    assert_eq!((d4, a4), (MISSING_PROJECT_BACKOFF_MAX, 4));

    // 3. Clearing releases board, repo, and path holds.
    backoff.clear_for(&board, &repos, &gone_path);
    assert!(!backoff.is_board_held(&board, t0));
    assert!(!backoff.is_repo_held(&repos[0], t0));
    assert!(!backoff.is_path_held(&gone_path, t0));
}

#[tokio::test]
async fn missing_local_project_cancels_run_records_trail_drop_holds_repo_and_never_fails() {
    use crate::runner::FakeRunner;

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let healthy_dir = dir.path().join("healthy");
    std::fs::create_dir_all(&healthy_dir).unwrap();
    let missing_dir = dir.path().join("gone-repo");
    // Intentionally do NOT create `missing_dir` to exercise `FolderGone`.
    let t0: Timestamp = "2026-12-22T09:05:00Z".parse().unwrap();

    let healthy_repo = "github.com/syz51/agent-board".to_owned();
    let unconfigured_repo = "github.com/acme/docs".to_owned();
    let gone_repo = "github.com/acme/gone-repo".to_owned();

    let docs_board: BoardSlug = "docs-2".parse().unwrap();
    let gone_board: BoardSlug = "gone-board".parse().unwrap();
    let run_unconf: RunId = "run-missing-unconf".parse().unwrap();
    let run_gone: RunId = "run-missing-gone".parse().unwrap();

    let make_board_json = |slug: &BoardSlug, repo: &str, autopilot: bool| {
        serde_json::json!({
            "slug": slug,
            "title": slug.as_str(),
            "goal": "",
            "repos": [repo],
            "status": "active",
            "autopilot": autopilot,
            "coordinator": null,
            "home_devices": ["test-mac"],
            "counts": {
                "open": 1, "doing": 0, "blocked": 0, "review": 0,
                "done": 0, "dropped": 0, "ready": 1, "ready_auto": 1,
            },
            "open_asks": 0,
            "created_at": t0.to_rfc3339(),
            "updated_at": t0.to_rfc3339(),
        })
    };

    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("GET".to_owned(), format!("/v1/boards/{docs_board}")),
            (
                StatusCode::OK,
                make_board_json(&docs_board, &unconfigured_repo, false),
            ),
        );
        responses.insert(
            ("GET".to_owned(), format!("/v1/boards/{gone_board}")),
            (
                StatusCode::OK,
                make_board_json(&gone_board, &gone_repo, true),
            ),
        );
        for (rid, bslug, kind) in [
            (&run_unconf, &docs_board, "verdict"),
            (&run_gone, &gone_board, "worker"),
        ] {
            responses.insert(
                ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
                (
                    StatusCode::OK,
                    serde_json::json!({
                        "id": rid,
                        "board": bslug,
                        "device": "test-dev",
                        "kind": kind,
                        "origin": "managed",
                        "runner": "acp",
                        "state": "cancelled",
                        "cost_units": 1,
                        "created_at": t0.to_rfc3339(),
                        "updated_at": t0.to_rfc3339(),
                    }),
                ),
            );
        }
        responses.insert(
            (
                "PUT".to_owned(),
                "/v1/devices/test-dev/heartbeat".to_owned(),
            ),
            (
                StatusCode::OK,
                serde_json::json!({
                    "name": "test-dev",
                    "role": "runner",
                    "status": "online",
                    "drain": false,
                    "capabilities": [],
                    "runners": ["acp", "deterministic"],
                    "repos": [healthy_repo],
                    "taints": [],
                    "preference": 0,
                    "protocol_features": ["v1-json"],
                    "heartbeat_at": t0.to_rfc3339(),
                }),
            ),
        );
    }

    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        capabilities: vec!["git:cloneable".into(), "tool:xcode".into()],
        ..Config::default()
    };
    cfg.projects
        .insert(healthy_repo.clone(), healthy_dir.clone());
    cfg.projects.insert(gone_repo.clone(), missing_dir.clone());

    let runner = Arc::new(FakeRunner::new("acp"));
    let mut daemon = srv.make_daemon(&home, cfg, UsageSource::Server);
    daemon.runners = RunnerRegistry::new().with_runner(Arc::clone(&runner) as Arc<dyn Runner>);

    // Heartbeat never advertises unimplemented `git:cloneable`, while initially listing
    // both configured repos before the missing folder is observed.
    let hb0 = daemon.build_heartbeat_at(t0);
    assert!(!hb0.capabilities.contains(&"git:cloneable".to_owned()));
    assert_eq!(hb0.repos, vec![gone_repo.clone(), healthy_repo.clone()]);

    // Case 1: Unconfigured repo (`docs-2`, `RunKind::Verdict`): cancels run with
    // Trail Rule drop, never invokes runner, never marks `Failed`, and holds locally.
    let claimed_unconf = ClaimedRun {
        run: board_proto::Run {
            id: run_unconf.clone(),
            board: Some(docs_board.clone()),
            task_id: None,
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind: RunKind::Verdict,
            origin: board_proto::RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: RunState::Leased,
            cost_units: 1,
            policy_version: None,
            title: Some("docs-2 verdict".to_owned()),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            reason: None,
            conflict_locks: vec![],
            outcome: None,
            lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: t0,
            updated_at: t0,
        },
        board: docs_board.clone(),
        task_id: None,
        tasks: vec![],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };
    let mut merge_deferred = BTreeMap::new();
    let exec1 = daemon
        .execute_claimed_run(claimed_unconf, t0, &mut merge_deferred)
        .await;
    assert!(exec1.stop_pull_tick);
    assert!(exec1.missing_project_held);
    assert!(runner.spawns().is_empty(), "runner must not be spawned");
    assert!(
        daemon
            .missing_project_backoffs
            .is_board_held(&docs_board, t0)
    );
    assert!(
        daemon
            .missing_project_backoffs
            .is_repo_held(&unconfigured_repo, t0)
    );
    assert_eq!(
        daemon
            .db
            .get_local_run(run_unconf.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Cancelled
    );

    // Case 2: Configured repo whose folder vanished on disk (`gone-repo`): cancels run,
    // records Trail Rule drop, and removes `gone-repo` from `available_repos` / heartbeats.
    let claimed_gone = ClaimedRun {
        run: board_proto::Run {
            id: run_gone.clone(),
            board: Some(gone_board.clone()),
            task_id: None,
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind: RunKind::Worker,
            origin: board_proto::RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: RunState::Leased,
            cost_units: 2,
            policy_version: None,
            title: Some("gone-board worker".to_owned()),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            reason: None,
            conflict_locks: vec![],
            outcome: None,
            lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: t0,
            updated_at: t0,
        },
        board: gone_board.clone(),
        task_id: None,
        tasks: vec![],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };
    let exec2 = daemon
        .execute_claimed_run(claimed_gone, t0, &mut merge_deferred)
        .await;
    assert!(exec2.stop_pull_tick);
    assert!(exec2.missing_project_held);
    assert!(runner.spawns().is_empty(), "runner must not be spawned");
    assert_eq!(daemon.available_repos(t0), vec![healthy_repo.clone()]);
    assert_eq!(daemon.build_heartbeat_at(t0).repos, vec![healthy_repo]);

    // Both runs were PATCHed to `cancelled` (never `failed`)!
    let bodies = srv.bodies.lock().unwrap();
    for (rid, expected_snippet) in [
        (&run_unconf, "no T3 project for github.com/acme/docs"),
        (&run_gone, "is missing on this device"),
    ] {
        let patches: Vec<_> = bodies
            .iter()
            .filter(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{rid}"))
            .map(|(_, _, b)| b.clone())
            .collect();
        assert_eq!(patches.len(), 1, "expected 1 PATCH for {rid}: {patches:?}");
        assert_eq!(patches[0]["state"], "cancelled");
        let reason = patches[0]["reason"].as_str().unwrap();
        assert!(
            reason.contains(expected_snippet),
            "unexpected cancel reason for {rid}: {reason}"
        );
        assert!(
            reason.contains("trail: state/daemon-drops.jsonl"),
            "expected trail path in cancel reason for {rid}: {reason}"
        );
    }

    // Trail Rule records written to `$BOARD_HOME/state/daemon-drops.jsonl`.
    let drops_path = home.state_dir().join("daemon-drops.jsonl");
    let drops: Vec<serde_json::Value> = std::fs::read_to_string(&drops_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        drops.iter().any(|v| {
            v["kind"] == "missing_local_project"
                && v["board"] == docs_board.as_str()
                && v["subject"]["run_id"] == run_unconf.as_str()
                && v["subject"]["missing_kind"] == "unconfigured"
        }),
        "expected unconfigured missing_local_project trail record: {drops:?}"
    );
    assert!(
        drops.iter().any(|v| {
            v["kind"] == "missing_local_project"
                && v["board"] == gone_board.as_str()
                && v["subject"]["run_id"] == run_gone.as_str()
                && v["subject"]["missing_kind"] == "folder_gone"
        }),
        "expected folder_gone missing_local_project trail record: {drops:?}"
    );

    // Active per-board dispatcher warnings persisted for `board status --board <slug>`.
    let warnings = state::load_dispatcher_warnings(&home);
    let config_path = home.config_path().display().to_string();
    let docs_warn = warnings
        .boards
        .get(&docs_board)
        .expect("docs-2 dispatcher warning persisted");
    assert_eq!(docs_warn.kind, "missing_project");
    assert_eq!(
        docs_warn.trail_file.as_deref(),
        Some("state/daemon-drops.jsonl")
    );
    assert!(
        docs_warn.message.contains("github.com/acme/docs")
            && docs_warn.message.contains(&config_path),
        "unexpected docs-2 warning: {}",
        docs_warn.message
    );
    let gone_warn = warnings
        .boards
        .get(&gone_board)
        .expect("gone-board dispatcher warning persisted");
    assert_eq!(gone_warn.kind, "missing_project");
    assert_eq!(
        gone_warn.trail_file.as_deref(),
        Some("state/daemon-drops.jsonl")
    );
    assert!(
        gone_warn.message.contains("is missing on this device")
            && gone_warn.message.contains(&config_path),
        "unexpected gone-board warning: {}",
        gone_warn.message
    );
}

#[tokio::test]
async fn pull_dispatch_missing_project_writes_trail_hold_and_warning_then_clears() {
    use crate::runner::FakeRunner;

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let t0: Timestamp = "2026-12-22T11:00:00Z".parse().unwrap();

    let handbook: BoardSlug = "handbook".parse().unwrap();
    let repo = "github.com/acme/handbook";
    let board_json = serde_json::json!({
        "slug": handbook,
        "title": "Handbook",
        "goal": "",
        "repos": [repo],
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
    });
    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("GET".to_owned(), "/v1/boards".to_owned()),
            (StatusCode::OK, serde_json::json!([board_json])),
        );
        responses.insert(
            ("GET".to_owned(), "/v1/usage".to_owned()),
            (
                StatusCode::NOT_FOUND,
                serde_json::json!({"code": "not_found", "message": "none", "next": "none"}),
            ),
        );
        responses.insert(
            ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!({
                    "claimed": [],
                    "holds_summary": [{
                        "reason": "repo",
                        "count": 1,
                        "detail": "device lacks repo \"github.com/acme/handbook\""
                    }]
                }),
            ),
        );
        responses.insert(
            ("GET".to_owned(), "/v1/devices/test-mac/wakes".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        responses.insert(
            ("GET".to_owned(), "/v1/agents".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
    }

    let cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some("test-mac".parse().unwrap()),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.save(&home).unwrap();
    let runner = FakeRunner::new("acp");
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_runner(runner);

    // 1. Pull reconcile returns 0 claims (server filtered unmapped repo), yet proactive
    //    check writes a Trail Rule hold and active warning for `handbook`.
    daemon.reconcile(t0).await.unwrap();
    let config_path = home.config_path().display().to_string();
    let holds_path = home.state_dir().join("device-holds.jsonl");
    let holds: Vec<serde_json::Value> = std::fs::read_to_string(&holds_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(holds.len(), 1, "expected 1 Trail Rule hold: {holds:?}");
    assert_eq!(holds[0]["kind"], "missing_project");
    assert_eq!(holds[0]["board"], "handbook");
    let cause = holds[0]["cause"].as_str().unwrap();
    assert!(
        cause.contains(repo) && cause.contains(&config_path),
        "{cause}"
    );

    let warnings = state::load_dispatcher_warnings(&home);
    assert!(warnings.boards.contains_key(&handbook));

    // 2. Second pull reconcile does not duplicate the Trail Rule line.
    daemon.reconcile(t0 + TimeDelta::minutes(1)).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(&holds_path)
            .unwrap()
            .lines()
            .count(),
        1
    );

    // 3. Adding `[board_projects]` resolves the hold and clears the active warning.
    let proj_dir = dir.path().join("handbook-board-src");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let mut updated_cfg = Config::load(&home).unwrap();
    updated_cfg
        .board_projects
        .insert(handbook.clone(), proj_dir);
    updated_cfg.save(&home).unwrap();

    daemon.reconcile(t0 + TimeDelta::minutes(2)).await.unwrap();
    let warnings_after = state::load_dispatcher_warnings(&home);
    assert!(
        !warnings_after.boards.contains_key(&handbook),
        "warning must clear once [board_projects] is configured: {warnings_after:?}"
    );
}

#[tokio::test]
async fn pull_dispatch_hold_persists_across_restart_dedups_per_cause_and_reemits_after_hold_kept() {
    use crate::interactive_host::{InteractiveHost, RunningBatch, SessionInfo};
    use crate::runner::FakeRunner;
    use futures_util::future::BoxFuture;
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct ToggleT3Host {
        fail_listing: AtomicBool,
    }

    impl InteractiveHost for ToggleT3Host {
        fn kind(&self) -> &'static str {
            "t3"
        }
        fn agent_source(&self) -> AgentSource {
            AgentSource::T3
        }
        fn native_id_key(&self) -> &'static str {
            "t3_thread_id"
        }
        fn session_info<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            Box::pin(async { Ok(None) })
        }
        fn send<'a>(&'a self, _: &'a str, _: &'a str, _: SendMode) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn recent_messages<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<Option<crate::interactive_host::RecentMessages>>> {
            Box::pin(async { Ok(None) })
        }
        fn running_sessions_batch<'a>(
            &'a self,
            _: &'a [&'a Path],
        ) -> BoxFuture<'a, Option<RunningBatch>> {
            let fail = self.fail_listing.load(Ordering::SeqCst);
            Box::pin(async move {
                Some(RunningBatch {
                    sessions: BTreeSet::new(),
                    unread: if fail {
                        vec!["t3 list failed: connection refused".to_owned()]
                    } else {
                        Vec::new()
                    },
                    holds: Vec::new(),
                })
            })
        }
    }

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let t0: Timestamp = "2026-12-22T11:00:00Z".parse().unwrap();

    let handbook: BoardSlug = "handbook".parse().unwrap();
    let repo = "github.com/acme/handbook";
    let board_json = serde_json::json!({
        "slug": handbook,
        "title": "Handbook",
        "goal": "",
        "repos": [repo],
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
    });
    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("GET".to_owned(), "/v1/boards".to_owned()),
            (StatusCode::OK, serde_json::json!([board_json])),
        );
        responses.insert(
            ("GET".to_owned(), "/v1/usage".to_owned()),
            (
                StatusCode::NOT_FOUND,
                serde_json::json!({"code": "not_found", "message": "none", "next": "none"}),
            ),
        );
        responses.insert(
            ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!({
                    "claimed": [],
                    "holds_summary": [{
                        "reason": "repo",
                        "count": 1,
                        "detail": "device lacks repo \"github.com/acme/handbook\""
                    }]
                }),
            ),
        );
        responses.insert(
            ("GET".to_owned(), "/v1/devices/test-mac/wakes".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        responses.insert(
            ("GET".to_owned(), "/v1/agents".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
    }

    let other_dir = dir.path().join("other");
    std::fs::create_dir_all(&other_dir).unwrap();
    let mut cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some("test-mac".parse().unwrap()),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects
        .insert("github.com/acme/other".to_owned(), other_dir);
    cfg.save(&home).unwrap();

    let host = Arc::new(ToggleT3Host {
        fail_listing: AtomicBool::new(false),
    });
    let build_daemon = || {
        srv.make_daemon(&home, cfg.clone(), UsageSource::Server)
            .with_runner(FakeRunner::new("t3"))
            .with_interactive_host(Some(Arc::clone(&host) as Arc<dyn InteractiveHost>))
    };

    let holds_path = home.state_dir().join("device-holds.jsonl");
    let read_missing_project_holds = || -> Vec<serde_json::Value> {
        std::fs::read_to_string(&holds_path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .filter(|v| v["kind"] == "missing_project")
            .collect()
    };

    // 1. Initial reconcile writes 1 Trail Rule hold line and persists `state.holds` to daemon.db.
    let mut daemon = build_daemon();
    daemon.reconcile(t0).await.unwrap();
    let held = read_missing_project_holds();
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0]["unread"], serde_json::json!([]));

    // Same-process reconcile 1m later writes no duplicate.
    daemon.reconcile(t0 + TimeDelta::minutes(1)).await.unwrap();
    assert_eq!(read_missing_project_holds().len(), 1);

    // 2. Restarting the daemon reloads persisted `state.holds` and writes no second record.
    drop(daemon);
    let mut restarted = build_daemon();
    restarted
        .reconcile(t0 + TimeDelta::minutes(2))
        .await
        .unwrap();
    assert_eq!(
        read_missing_project_holds().len(),
        1,
        "restarted daemon must deduplicate persisted state.holds"
    );

    // 3. When the interactive host fails listing (`unread` non-empty), the hold gets a distinct
    //    per-cause line (`unread` populated) and deduplicates repeats under that cause.
    host.fail_listing.store(true, Ordering::SeqCst);
    let t_unread = t0 + TimeDelta::minutes(3);
    restarted.reconcile(t_unread).await.unwrap();
    restarted
        .reconcile(t_unread + TimeDelta::minutes(1))
        .await
        .unwrap();
    let held = read_missing_project_holds();
    assert_eq!(held.len(), 2, "{held:?}");
    assert_eq!(held[0]["unread"], serde_json::json!([]));
    assert_eq!(held[1]["unread"].as_array().unwrap().len(), 1);

    // 4. Once `HOLD_KEPT` (7 days) elapses, `Daemon::reconcile` prunes expired `state.holds`
    //    entries and writes a fresh Trail Rule record.
    host.fail_listing.store(false, Ordering::SeqCst);
    let after_week = t0 + HOLD_KEPT + TimeDelta::minutes(5);
    restarted.reconcile(after_week).await.unwrap();
    let held = read_missing_project_holds();
    assert_eq!(
        held.len(),
        3,
        "expected fresh hold line after HOLD_KEPT expiry: {held:?}"
    );
    assert_eq!(held[2]["unread"], serde_json::json!([]));

    // A restart right after the post-HOLD_KEPT re-emission deduplicates the new entry too.
    drop(restarted);
    let mut restarted_after_week = build_daemon();
    restarted_after_week
        .reconcile(after_week + TimeDelta::minutes(1))
        .await
        .unwrap();
    assert_eq!(read_missing_project_holds().len(), 3);
}

#[test]
fn is_gh_auth_error_classifies_auth_failures_and_excludes_non_auth_errors() {
    // Positive: device-wide GitHub CLI auth errors.
    for msg in [
        "gh pr view failed: HTTP 401: Bad Credentials (https://api.github.com/graphql)",
        "gh pr view failed: HTTP 401: Bad Credentials",
        "gh pr merge --merge failed: HTTP 401: Unauthorized",
        "gh pr view failed: 401 Unauthorized",
        "gh pr view failed: You are not logged into any GitHub hosts. To log in, run: gh auth login",
        "To get started with GitHub CLI, please run:  gh auth login",
        "gh api repos/org/repo/commits/abc/check-runs failed: The token in default is invalid.",
        "gh api failed: The token in GITHUB_TOKEN has expired",
        "gh pr view failed: invalid token",
        "gh pr view failed: token is invalid",
        "gh pr view failed: token has expired",
        "gh api graphql failed: Requires authentication",
        "gh pr ready failed: Authentication failed",
        "gh pr view failed: failed to authenticate with github.com",
        "gh pr view failed: no oauth token found",
        "GH PR VIEW FAILED: BAD CREDENTIALS",
    ] {
        assert!(
            is_gh_auth_error(msg),
            "expected gh auth error to match: {msg}"
        );
    }

    // Negative: repo-scoped 403/404, rate limits, mergeability, or transient network errors.
    for msg in [
        "gh pr view failed: HTTP 403: API rate limit exceeded for user ID 123",
        "gh pr view failed: HTTP 403: Resource not accessible by integration",
        "gh pr merge --merge failed: HTTP 403: To grant this token access to the organization, run gh auth refresh",
        "gh pr merge --merge failed: HTTP 403: Must have push access to repository",
        "gh api failed: You have exceeded a secondary rate limit",
        "gh pr view failed: HTTP 404: Not Found",
        "gh pr view failed: GraphQL: Could not resolve to a PullRequest with the number of 999",
        "gh pr merge --merge failed: Pull request is not mergeable",
        "gh pr view failed: dial tcp: lookup api.github.com: no such host",
        "gh api failed: HTTP 502: Bad Gateway",
        "gh pr view failed: HTTP 403: Bad Credentials",
    ] {
        assert!(
            !is_gh_auth_error(msg),
            "expected non-auth/repo-scoped error to be excluded: {msg}"
        );
    }
}

#[tokio::test]
async fn gh_auth_backoff_records_trail_withholds_merge_expires_and_clears_on_success() {
    use crate::gh::{Checks, MergeState, MergeSubmit, PullRequest, ReviewDecision, Updated};
    use crate::runner::FakeRunner;
    use std::sync::Mutex;

    enum GhMode {
        Fail(String),
        Merged,
    }

    struct ToggleGh(Arc<Mutex<GhMode>>);

    impl Gh for ToggleGh {
        fn view<'a>(
            &'a self,
            _project: &'a Path,
            pr: &'a str,
        ) -> BoxFuture<'a, Result<PullRequest>> {
            let mode = Arc::clone(&self.0);
            let pr = pr.to_owned();
            Box::pin(async move {
                match &*mode.lock().unwrap() {
                    GhMode::Fail(msg) => anyhow::bail!("{msg}"),
                    GhMode::Merged => Ok(PullRequest {
                        url: pr,
                        state: PrState::Merged,
                        draft: false,
                        base_ref: "main".to_owned(),
                        head_ref: "task/factory-1".to_owned(),
                        head_oid: "1111111111111111111111111111111111111111".to_owned(),
                        cross_repository: false,
                        merge_commit: Some("2222222222222222222222222222222222222222".to_owned()),
                        merge_state: MergeState::Clean,
                        draft_mergeable: false,
                        review_decision: ReviewDecision::Approved,
                        checks: Checks::Passed,
                        passed_checks: vec!["ci".to_owned()],
                        billing_refused_checks: Vec::new(),
                    }),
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
        ) -> BoxFuture<'a, Result<Updated>> {
            Box::pin(async { Ok(Updated::Done) })
        }

        fn merge<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
            _head: &'a str,
        ) -> BoxFuture<'a, Result<MergeSubmit>> {
            Box::pin(async { Ok(MergeSubmit::Submitted) })
        }
    }

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    let t0: Timestamp = "2026-12-29T14:00:00Z".parse().unwrap();

    let board_slug: BoardSlug = "factory".parse().unwrap();
    let task_id: TaskId = "factory-1".parse().unwrap();
    let repo_key = "github.com/org/factory".to_owned();
    let pr_url = "https://github.com/org/factory/pull/42";

    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Factory",
        "goal": "",
        "repos": [repo_key],
        "status": "active",
        "autopilot": true,
        "coordinator": null,
        "home_devices": ["test-mac"],
        "counts": {
            "open": 0, "doing": 0, "blocked": 0, "review": 1,
            "done": 0, "dropped": 0, "ready": 0, "ready_auto": 0,
        },
        "open_asks": 0,
        "created_at": t0.to_rfc3339(),
        "updated_at": t0.to_rfc3339(),
    });
    let task_json = serde_json::json!({
        "id": task_id,
        "board": board_slug,
        "parent": null,
        "title": "Merge PR",
        "body": "",
        "acceptance": "tests pass",
        "priority": "p2",
        "status": "review",
        "blocked_reason": null,
        "owner": null,
        "owner_stale": false,
        "blockers": [],
        "ready": false,
        "auto": true,
        "repo": repo_key,
        "version": 2,
        "created_by": "t3:user",
        "created_at": t0.to_rfc3339(),
        "updated_at": t0.to_rfc3339(),
    });
    let mut done_task_json = task_json.clone();
    done_task_json["status"] = serde_json::json!("done");
    let task_detail_json = serde_json::json!({
        "task": task_json,
        "notes": [{
            "id": 10,
            "task": task_id,
            "agent": "antigravity:rev1",
            "kind": "decision",
            "text": format!("review: pass\npr: {pr_url}\nhead: 1111111111111111111111111111111111111111\nall checks passed"),
            "at": t0.to_rfc3339(),
        }],
        "evidence": [],
        "blocks": [],
        "children": [],
        "history": [],
    });

    {
        let mut responses = srv.responses.lock().unwrap();
        responses.insert(
            ("GET".to_owned(), "/v1/boards".to_owned()),
            (StatusCode::OK, serde_json::json!([board_json])),
        );
        responses.insert(
            ("GET".to_owned(), format!("/v1/tasks/{task_id}")),
            (StatusCode::OK, task_detail_json),
        );
        responses.insert(
            ("PATCH".to_owned(), format!("/v1/tasks/{task_id}")),
            (StatusCode::OK, task_json),
        );
        responses.insert(
            ("POST".to_owned(), format!("/v1/tasks/{task_id}/notes")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": 11,
                    "task": task_id,
                    "agent": "dispatch:test-mac",
                    "kind": "note",
                    "text": "merged",
                    "at": t0.to_rfc3339(),
                }),
            ),
        );
        responses.insert(
            ("POST".to_owned(), format!("/v1/tasks/{task_id}/done")),
            (StatusCode::OK, done_task_json),
        );
        responses.insert(
            ("GET".to_owned(), "/v1/runs".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!([{
                    "id": "run-review-1",
                    "board": board_slug,
                    "task_id": task_id,
                    "agent_id": "antigravity:rev1",
                    "device": "test-mac",
                    "kind": "review",
                    "origin": "managed",
                    "runner": "acp",
                    "state": "succeeded",
                    "cost_units": 1,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }]),
            ),
        );
        responses.insert(
            ("POST".to_owned(), "/v1/agents".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": "dispatch:test-mac",
                    "handle": "dispatch:test-mac",
                    "device": "test-mac",
                    "runtime": "claude",
                    "role": "coordinator",
                    "native_ids": {},
                    "state": "running",
                    "boards": [],
                    "last_seen": t0.to_rfc3339(),
                    "created_at": t0.to_rfc3339(),
                }),
            ),
        );
        responses.insert(
            ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!({ "claimed": [], "holds_summary": [] }),
            ),
        );
        responses.insert(
            ("GET".to_owned(), "/v1/devices/test-mac/wakes".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        responses.insert(
            (
                "PUT".to_owned(),
                "/v1/devices/test-mac/heartbeat".to_owned(),
            ),
            (StatusCode::OK, serde_json::json!({})),
        );
        for id in [
            "run-gh-403",
            "run-gh-auth-1",
            "run-gh-auth-2",
            "run-gh-ok-3",
        ] {
            responses.insert(
                ("PATCH".to_owned(), format!("/v1/runs/{id}")),
                (
                    StatusCode::OK,
                    serde_json::json!({
                        "id": id,
                        "board": board_slug,
                        "task_id": task_id,
                        "device": "test-mac",
                        "kind": "merge",
                        "origin": "managed",
                        "runner": "deterministic",
                        "state": "running",
                        "cost_units": 1,
                        "created_at": t0.to_rfc3339(),
                        "updated_at": t0.to_rfc3339(),
                    }),
                ),
            );
        }
    }

    let make_merge_claimed = |id: &str, at: Timestamp| -> ClaimedRun {
        ClaimedRun {
            run: board_proto::Run {
                id: id.parse().unwrap(),
                board: Some(board_slug.clone()),
                task_id: Some(task_id.clone()),
                agent_id: None,
                device: "test-mac".parse().unwrap(),
                kind: RunKind::Merge,
                origin: board_proto::RunOrigin::Managed,
                runner: DETERMINISTIC_RUNNER_KIND.to_owned(),
                state: RunState::Leased,
                cost_units: 1,
                policy_version: None,
                title: Some("merge factory-1".to_owned()),
                worktree_branch: None,
                cwd: None,
                attach_hint: None,
                transcript_uri: None,
                transcript_sha256: None,
                reason: None,
                conflict_locks: vec![],
                outcome: None,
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
        }
    };

    let last_claim = || -> serde_json::Value {
        let claims: Vec<serde_json::Value> = srv
            .bodies
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
            .map(|(_, _, b)| b.clone())
            .collect();
        assert_eq!(claims.len(), 1, "expected 1 dispatch/claim: {claims:?}");
        claims.into_iter().next().unwrap()
    };

    let gh_mode = Arc::new(Mutex::new(GhMode::Fail(
        "gh pr view failed: HTTP 403: API rate limit exceeded".to_owned(),
    )));
    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects.insert(repo_key.clone(), repo_dir.clone());

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let fake_t3 = Arc::new(FakeRunner::new("t3"));
    let mut daemon = srv
        .make_daemon_with_t3(&home, cfg, UsageSource::Server, NoopT3)
        .with_gh(ToggleGh(Arc::clone(&gh_mode)));
    daemon.runners = RunnerRegistry::new()
        .with_runner(Arc::clone(&fake_t3) as Arc<dyn Runner>)
        .with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);
    daemon.boards.insert(
        board_slug.clone(),
        serde_json::from_value(board_json.clone()).unwrap(),
    );

    let all_kinds = serde_json::json!([
        "worker",
        "review",
        "verdict",
        "triage",
        "goal",
        "curate",
        "command",
        "merge",
        "housekeeping",
    ]);
    let without_merge_kinds = serde_json::json!([
        "worker",
        "review",
        "verdict",
        "triage",
        "goal",
        "curate",
        "command",
        "housekeeping",
    ]);

    // 1. Baseline: RunKind::Merge is included in dispatch/claim.
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t0).await.unwrap();
    assert_eq!(last_claim()["supported_kinds"], all_kinds);

    // 2. Non-auth 403/rate-limit failure must NOT enter device-wide gh auth backoff.
    let mut merge_deferred = BTreeMap::new();
    let exec_403 = daemon
        .execute_claimed_run(
            make_merge_claimed("run-gh-403", t0),
            t0,
            &mut merge_deferred,
        )
        .await;
    assert!(!exec_403.deferred_merge);
    assert!(!daemon.is_gh_auth_backed_off(t0));
    let fail_403_patch = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(m, p, b)| m == "PATCH" && p == "/v1/runs/run-gh-403" && b["state"] == "failed")
        .map(|(_, _, b)| b.clone())
        .expect("failed PATCH for run-gh-403");
    let fail_403_reason = fail_403_patch["reason"].as_str().unwrap_or_default();
    assert!(
        fail_403_reason.contains("HTTP 403") && !fail_403_reason.contains("gh auth backed off"),
        "403 error should fail without gh auth backoff: {fail_403_reason}"
    );
    let trail_path = home.state_dir().join("daemon-drops.jsonl");
    let gh_trails_after_403: Vec<serde_json::Value> = std::fs::read_to_string(&trail_path)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|v| v["kind"] == "runner_auth_backoff" && v["subject"]["runner"] == "gh")
        .collect();
    assert!(
        gh_trails_after_403.is_empty(),
        "403 rate-limit error must not write gh auth backoff trail record: {gh_trails_after_403:?}"
    );
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t0 + TimeDelta::seconds(1)).await.unwrap();
    assert_eq!(last_claim()["supported_kinds"], all_kinds);

    // 3. HTTP 401 Bad Credentials enters 60s device-wide backoff and writes Trail Rule record.
    *gh_mode.lock().unwrap() = GhMode::Fail(
        "gh pr view failed: HTTP 401: Bad Credentials (https://api.github.com/graphql)".to_owned(),
    );
    merge_deferred.clear();
    let exec_401 = daemon
        .execute_claimed_run(
            make_merge_claimed("run-gh-auth-1", t0),
            t0,
            &mut merge_deferred,
        )
        .await;
    assert!(exec_401.deferred_merge);
    assert!(daemon.is_gh_auth_backed_off(t0 + TimeDelta::seconds(30)));
    assert!(!daemon.is_gh_auth_backed_off(t0 + TimeDelta::seconds(60)));

    let trail_lines: Vec<serde_json::Value> = std::fs::read_to_string(&trail_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        trail_lines
            .iter()
            .any(|v| v["kind"] == "runner_auth_backoff"
                && v["board"] == "factory"
                && v["task"] == "factory-1"
                && v["subject"]["runner"] == "gh"
                && v["subject"]["run_id"] == "run-gh-auth-1"
                && v["subject"]["backoff_secs"] == 60
                && v["subject"]["attempts"] == 1),
        "expected gh runner_auth_backoff trail record: {trail_lines:?}"
    );
    let fail_patch = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(m, p, b)| m == "PATCH" && p == "/v1/runs/run-gh-auth-1" && b["state"] == "failed")
        .map(|(_, _, b)| b.clone())
        .expect("failed PATCH for run-gh-auth-1");
    let fail_reason = fail_patch["reason"].as_str().unwrap_or_default();
    assert!(
        fail_reason.contains("gh auth backed off")
            && fail_reason.contains("trail: state/daemon-drops.jsonl"),
        "unexpected fail reason: {fail_reason}"
    );

    // 4. While backed off, pull_dispatch omits RunKind::Merge while keeping LLM + housekeeping.
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t0 + TimeDelta::seconds(30)).await.unwrap();
    let during_backoff = last_claim();
    assert_eq!(during_backoff["supported_kinds"], without_merge_kinds);
    let runners: Vec<&str> = during_backoff["runners"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(serde_json::Value::as_str)
        .collect();
    assert!(runners.contains(&"acp"));
    assert!(runners.contains(&"t3"));
    assert!(runners.contains(&"deterministic"));

    // 5. After expiry (t0 + 60s), RunKind::Merge resumes; another 401 escalates to 120s.
    let t1 = t0 + TimeDelta::seconds(60);
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t1).await.unwrap();
    assert_eq!(last_claim()["supported_kinds"], all_kinds);

    merge_deferred.clear();
    let exec_401_2 = daemon
        .execute_claimed_run(
            make_merge_claimed("run-gh-auth-2", t1),
            t1,
            &mut merge_deferred,
        )
        .await;
    assert!(exec_401_2.deferred_merge);
    assert!(daemon.is_gh_auth_backed_off(t1 + TimeDelta::seconds(119)));
    assert!(!daemon.is_gh_auth_backed_off(t1 + TimeDelta::seconds(120)));

    let trail_lines_2: Vec<serde_json::Value> = std::fs::read_to_string(&trail_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        trail_lines_2
            .iter()
            .any(|v| v["kind"] == "runner_auth_backoff"
                && v["subject"]["runner"] == "gh"
                && v["subject"]["run_id"] == "run-gh-auth-2"
                && v["subject"]["backoff_secs"] == 120
                && v["subject"]["attempts"] == 2),
        "expected attempt-2 120s gh backoff trail record: {trail_lines_2:?}"
    );

    // 6. After expiry and re-authentication, an Ok(_) merge clears the backoff streak.
    let t2 = t1 + TimeDelta::seconds(120);
    *gh_mode.lock().unwrap() = GhMode::Merged;
    merge_deferred.clear();
    let exec_ok = daemon
        .execute_claimed_run(
            make_merge_claimed("run-gh-ok-3", t2),
            t2,
            &mut merge_deferred,
        )
        .await;
    assert!(!exec_ok.deferred_merge);
    assert!(
        srv.bodies
            .lock()
            .unwrap()
            .iter()
            .any(|(m, p, b)| m == "PATCH"
                && p == "/v1/runs/run-gh-ok-3"
                && b["state"] == "succeeded"),
        "run-gh-ok-3 should succeed"
    );
    assert!(!daemon.is_gh_auth_backed_off(t2));
    let (next_delay, _, next_attempts) = daemon
        .runner_auth_backoffs
        .next_schedule(GH_AUTH_BACKOFF_KEY, t2 + TimeDelta::seconds(5));
    assert_eq!((next_delay, next_attempts), (RUNNER_AUTH_BACKOFF_FIRST, 1));
    srv.bodies.lock().unwrap().clear();
    daemon.reconcile(t2 + TimeDelta::seconds(5)).await.unwrap();
    assert_eq!(last_claim()["supported_kinds"], all_kinds);

    // 7. Background bg_merges completion in renew_runs also records gh auth backoff and clears
    //    on subsequent success.
    let t3 = t2 + TimeDelta::seconds(10);
    let bg_fail_id: RunId = "run-bg-gh-401".parse().unwrap();
    let handle_fail = tokio::spawn(async {
        BgMergeResult {
            local_state: LocalRunState::Failed,
            check_self_restart: false,
            pending_sync: None,
            gh_auth_error: Some("gh api failed: HTTP 401: Bad Credentials".to_owned()),
        }
    });
    tokio::task::yield_now().await;
    while !handle_fail.is_finished() {
        tokio::task::yield_now().await;
    }
    daemon.bg_merges.insert(
        bg_fail_id.clone(),
        BgMergeEntry {
            task_id: task_id.clone(),
            cost_units: 1,
            handle: handle_fail,
        },
    );
    daemon.renew_runs(t3).await.unwrap();
    assert!(daemon.is_gh_auth_backed_off(t3 + TimeDelta::seconds(30)));

    let bg_ok_id: RunId = "run-bg-gh-ok".parse().unwrap();
    let handle_ok = tokio::spawn(async {
        BgMergeResult {
            local_state: LocalRunState::Finished,
            check_self_restart: false,
            pending_sync: None,
            gh_auth_error: None,
        }
    });
    tokio::task::yield_now().await;
    while !handle_ok.is_finished() {
        tokio::task::yield_now().await;
    }
    daemon.bg_merges.insert(
        bg_ok_id,
        BgMergeEntry {
            task_id,
            cost_units: 1,
            handle: handle_ok,
        },
    );
    daemon
        .renew_runs(t3 + TimeDelta::seconds(35))
        .await
        .unwrap();
    assert!(!daemon.is_gh_auth_backed_off(t3 + TimeDelta::seconds(35)));
}

#[tokio::test]
async fn goal_run_from_older_server_without_claimed_repo_uses_primary_repo() {
    use crate::runner::FakeRunner;

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let primary_dir = dir.path().join("primary");
    std::fs::create_dir_all(&primary_dir).unwrap();
    let t0: Timestamp = "2026-12-22T09:05:00Z".parse().unwrap();
    let board_slug: BoardSlug = "research".parse().unwrap();
    let task_id: TaskId = "research-1".parse().unwrap();
    let run_id: RunId = "run-goal-old-srv".parse().unwrap();
    let primary_repo = "github.com/acme/research-lab".to_owned();
    let secondary_repo = "github.com/acme/profiler".to_owned();

    {
        let mut resp = srv.responses.lock().unwrap();
        resp.insert(
            ("GET".to_owned(), format!("/v1/boards/{board_slug}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "slug": board_slug,
                    "title": "Research",
                    "goal": "Ship multi-repo milestones",
                    "repos": [primary_repo, secondary_repo],
                    "status": "active",
                    "autopilot": true,
                    "coordinator": null,
                    "home_devices": ["test-mac"],
                    "counts": {
                        "open": 0, "doing": 0, "blocked": 0, "review": 0,
                        "done": 1, "dropped": 0, "ready": 0, "ready_auto": 0,
                    },
                    "open_asks": 0,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }),
            ),
        );
        resp.insert(
            ("GET".to_owned(), format!("/v1/tasks/{task_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "task": {
                        "id": task_id,
                        "board": board_slug,
                        "title": "profiler: finish trace fix",
                        "body": "Done in secondary repo.",
                        "acceptance": "",
                        "status": "done",
                        "priority": "p2",
                        "auto": true,
                        "ready": false,
                        "owner": null,
                        "owner_stale": false,
                        "blockers": [],
                        "repo": secondary_repo,
                        "created_by": "t3:a",
                        "version": 1,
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
        resp.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": run_id,
                    "board": board_slug,
                    "task_id": task_id,
                    "device": "test-dev",
                    "kind": "goal",
                    "origin": "managed",
                    "runner": "acp",
                    "state": "running",
                    "cost_units": 1,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t0.to_rfc3339(),
                }),
            ),
        );
        resp.insert(
            ("POST".to_owned(), format!("/v1/tasks/{task_id}/notes")),
            (
                StatusCode::CREATED,
                serde_json::json!({
                    "id": 1,
                    "task": task_id,
                    "agent": "dispatch:test-dev",
                    "kind": "note",
                    "text": "ok",
                    "at": t0.to_rfc3339(),
                }),
            ),
        );
        resp.insert(
            ("GET".to_owned(), "/v1/tasks".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        resp.insert(
            ("POST".to_owned(), "/v1/agents".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": "dispatch:test-dev",
                    "handle": "dispatch:test-dev",
                    "device": "test-dev",
                    "runtime": "antigravity",
                    "role": "coordinator",
                    "state": "running",
                    "last_seen": t0.to_rfc3339(),
                    "stale": false,
                }),
            ),
        );
    }

    // Host ONLY has `primary_repo` configured (NOT `secondary_repo`).
    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        runners: vec!["acp".to_owned()],
        ..Config::default()
    };
    cfg.projects.insert(primary_repo, primary_dir.clone());

    let runner = Arc::new(FakeRunner::new("acp"));
    let mut daemon = srv.make_daemon(&home, cfg, UsageSource::Server);
    daemon.runners = RunnerRegistry::new().with_runner(Arc::clone(&runner) as Arc<dyn Runner>);

    // Simulate an older server that omits `ClaimedRun.repo` (`repo: None`) on a `Goal` run
    // whose `task_id` is `last_done_task` in `secondary_repo`.
    let claimed = ClaimedRun {
        run: board_proto::Run {
            id: run_id.clone(),
            board: Some(board_slug.clone()),
            task_id: Some(task_id.clone()),
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind: RunKind::Goal,
            origin: board_proto::RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: RunState::Leased,
            cost_units: 1,
            policy_version: None,
            title: Some("goal review research".to_owned()),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            reason: None,
            conflict_locks: vec![],
            outcome: None,
            lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: t0,
            updated_at: t0,
        },
        board: board_slug,
        task_id: Some(task_id),
        tasks: vec![],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };
    let mut merge_deferred = BTreeMap::new();
    let exec = daemon
        .execute_claimed_run(claimed, t0, &mut merge_deferred)
        .await;
    assert!(
        !exec.missing_project_held,
        "Goal run must NOT trigger missing_local_project hold when primary repo is configured"
    );
    let spawns = runner.spawns();
    assert_eq!(
        spawns.len(),
        1,
        "Goal run must spawn on primary repo even when last_done_task targeted secondary repo; requests={:?}, bodies={:?}",
        srv.requests.lock().unwrap(),
        srv.bodies.lock().unwrap(),
    );
    assert_eq!(spawns[0].workdir, primary_dir);
}
