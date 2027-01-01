use super::*;

#[tokio::test]
async fn renew_runs_attaches_token_usage_outcome_on_terminal_transition() {
    use crate::runner::{FakeRunner, RunnerStatus};

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-25T03:00:00Z".parse().unwrap();

    let run_id: RunId = "run-telemetry-1".parse().unwrap();
    let board: BoardSlug = "factory".parse().unwrap();
    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": run_id,
                "board": board,
                "kind": "triage",
                "origin": "managed",
                "runner": "acp",
                "state": "succeeded",
                "cost_units": 1,
                "created_at": now.to_rfc3339(),
                "updated_at": now.to_rfc3339()
            }),
        ),
    );

    let fake = Arc::new(FakeRunner::new("acp"));
    fake.set_status(
        "sess-1",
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
        "sess-1",
        RunTokenUsage {
            tokens_in: 120_000,
            cached_tokens: 90_000,
            tokens_out: 2_400,
            reasoning_tokens: 600,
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
    daemon.state.managed_runs.insert(
        run_id.clone(),
        ManagedRun {
            run_id: run_id.clone(),
            board,
            kind: RunKind::Triage,
            task_id: None,
            tasks: vec![],
            runner: "acp".to_owned(),
            native_id: Some("sess-1".to_owned()),
            agent_id: Some("antigravity:sess-1".parse().unwrap()),
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: Some(dir.path().to_path_buf()),
            branch: None,
            cost_units: 1,
            title: "triage factory".to_owned(),
            started_at: now - TimeDelta::seconds(30),
            last_renewed_at: Some(now - TimeDelta::seconds(10)),
            lease_expires_at: Some(now + TimeDelta::minutes(2)),
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );

    daemon.renew_runs(now).await.unwrap();
    let patches: Vec<serde_json::Value> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{run_id}"))
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(patches.len(), 1, "expected one terminal PATCH: {patches:?}");
    assert_eq!(patches[0]["state"], "succeeded");
    assert_eq!(
        patches[0]["outcome"],
        serde_json::json!({
            "tokens_in": 120_000,
            "cached_tokens": 90_000,
            "tokens_out": 2_400,
            "reasoning_tokens": 600,
            "warm_cache_hit": true,
        })
    );
}

#[tokio::test]
async fn renew_runs_forwards_runner_status_reason_and_falls_back_when_absent() {
    use crate::runner::{FakeRunner, RunnerStatus};

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-12-28T10:00:00Z".parse().unwrap();
    let board: BoardSlug = "factory".parse().unwrap();

    let long_reason = "x".repeat(600);
    let expected_clipped = format!("{}…", "x".repeat(499));
    let cases = [
        (
            "run-reason-failed-concrete",
            "sess-failed-concrete",
            "failed",
            RunnerStatus {
                state: RunnerState::Failed,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: Some(dir.path().to_path_buf()),
                runs: Some(1),
                reason: Some(
                    "ACP stream idle for 1800009ms (exceeded 1800000ms idle timeout)".to_owned(),
                ),
            },
            "ACP stream idle for 1800009ms (exceeded 1800000ms idle timeout)".to_owned(),
        ),
        (
            "run-reason-failed-clipped",
            "sess-failed-clipped",
            "failed",
            RunnerStatus {
                state: RunnerState::Failed,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: Some(dir.path().to_path_buf()),
                runs: Some(1),
                reason: Some(long_reason),
            },
            expected_clipped,
        ),
        (
            "run-reason-failed-fallback",
            "sess-failed-fallback",
            "failed",
            RunnerStatus {
                state: RunnerState::Failed,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: Some(dir.path().to_path_buf()),
                runs: Some(1),
                reason: Some("   ".to_owned()),
            },
            "runner reported failed state".to_owned(),
        ),
        (
            "run-reason-cancelled-concrete",
            "sess-cancelled-concrete",
            "cancelled",
            RunnerStatus {
                state: RunnerState::Cancelled,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: Some(dir.path().to_path_buf()),
                runs: Some(1),
                reason: Some("operator cancelled via wake".to_owned()),
            },
            "operator cancelled via wake".to_owned(),
        ),
        (
            "run-reason-cancelled-fallback",
            "sess-cancelled-fallback",
            "cancelled",
            RunnerStatus {
                state: RunnerState::Cancelled,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: Some(dir.path().to_path_buf()),
                runs: Some(1),
                reason: None,
            },
            "runner reported cancelled state".to_owned(),
        ),
        (
            "run-reason-interrupted-concrete",
            "sess-interrupted-concrete",
            "orphaned",
            RunnerStatus {
                state: RunnerState::Gone,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: Some(dir.path().to_path_buf()),
                runs: Some(0),
                reason: Some("process exited before handshake".to_owned()),
            },
            "process exited before handshake".to_owned(),
        ),
        (
            "run-reason-interrupted-fallback",
            "sess-interrupted-fallback",
            "orphaned",
            RunnerStatus {
                state: RunnerState::Gone,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: Some(dir.path().to_path_buf()),
                runs: Some(0),
                reason: None,
            },
            "ACP run run-reason-interrupted-fallback interrupted before turn completed (runner state=Gone, runs=Some(0))".to_owned(),
        ),
    ];

    let fake = Arc::new(FakeRunner::new("acp"));
    let mut daemon = srv.make_daemon(
        &home,
        Config::default(),
        UsageSource::Antigravity {
            cli_bin: None,
            snapshots: vec![],
        },
    );

    for (run_id_str, sess_id, expected_state, status, _) in &cases {
        let run_id: RunId = run_id_str.parse().unwrap();
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": run_id,
                    "board": board,
                    "kind": "worker",
                    "origin": "managed",
                    "runner": "acp",
                    "state": expected_state,
                    "cost_units": 1,
                    "created_at": now.to_rfc3339(),
                    "updated_at": now.to_rfc3339()
                }),
            ),
        );
        fake.set_status(sess_id, status.clone());
        daemon.state.managed_runs.insert(
            run_id.clone(),
            ManagedRun {
                run_id,
                board: board.clone(),
                kind: RunKind::Worker,
                task_id: None,
                tasks: vec![],
                runner: "acp".to_owned(),
                native_id: Some((*sess_id).to_owned()),
                agent_id: Some(format!("antigravity:{sess_id}").parse().unwrap()),
                repo: None,
                project: None,
                worktree_id: None,
                worktree_path: Some(dir.path().to_path_buf()),
                branch: None,
                cost_units: 1,
                title: format!("test {run_id_str}"),
                started_at: now - TimeDelta::seconds(30),
                last_renewed_at: Some(now - TimeDelta::seconds(10)),
                lease_expires_at: Some(now + TimeDelta::minutes(2)),
                noted: false,
                waiting_external: false,
                last_event_seq: 0,
            },
        );
    }
    daemon.runners.register(fake);

    daemon.renew_runs(now).await.unwrap();

    let bodies = srv.bodies.lock().unwrap();
    for (run_id_str, _, expected_state, _, expected_reason) in &cases {
        let path = format!("/v1/runs/{run_id_str}");
        let patches: Vec<&serde_json::Value> = bodies
            .iter()
            .filter(|(m, p, _)| m == "PATCH" && p == &path)
            .map(|(_, _, b)| b)
            .collect();
        assert_eq!(
            patches.len(),
            1,
            "expected one terminal PATCH for {run_id_str}: {patches:?}"
        );
        assert_eq!(patches[0]["state"], *expected_state);
        assert_eq!(
            patches[0]["reason"].as_str(),
            Some(expected_reason.as_str()),
            "unexpected reason for {run_id_str}: {:?}",
            patches[0]
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn renew_runs_settles_acp_stop_reason_cancelled_as_cancelled_with_reason() {
    use crate::acp_runner::AcpRunner;
    use crate::config::AcpRunnerConfig;
    use crate::runner::{RunSpec, Runner};

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-12-28T23:00:00Z".parse().unwrap();
    let board: BoardSlug = "factory".parse().unwrap();
    let run_id: RunId = "run-acp-stop-cancelled-1".parse().unwrap();

    let script_path = dir.path().join("mock-acp-cancelled-reconcile.sh");
    let script = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"sess-reconcile-cancelled"}}'
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":${id},\"result\":{\"stopReason\":\"cancelled\"}}"
      sleep 30
      ;;
  esac
done
"#;
    crate::test_script::write_script(&script_path, script);

    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": run_id,
                "board": board,
                "kind": "worker",
                "origin": "managed",
                "runner": "acp",
                "state": "cancelled",
                "cost_units": 1,
                "created_at": now.to_rfc3339(),
                "updated_at": now.to_rfc3339()
            }),
        ),
    );

    let mut daemon = srv.make_daemon(
        &home,
        Config::default(),
        UsageSource::Antigravity {
            cli_bin: None,
            snapshots: vec![],
        },
    );
    let acp_runner = Arc::new(AcpRunner::new(
        AcpRunnerConfig {
            bin: Some(script_path),
            cancel_grace_secs: 0,
            ..AcpRunnerConfig::default()
        },
        home.clone(),
        daemon.db.clone(),
    ));
    let handle = acp_runner
        .spawn(
            &RunSpec {
                run_id: run_id.as_str().to_owned(),
                title: "reconcile stopReason=cancelled".to_owned(),
                prompt: "hello".to_owned(),
                model: None,
                worktree: None,
                metadata: BTreeMap::from([("board".to_owned(), board.as_str().to_owned())]),
            },
            dir.path(),
        )
        .await
        .unwrap();

    // Wait for AcpRunner to process stopReason="cancelled" and reach RunnerState::Cancelled.
    let mut final_status = None;
    for _ in 0..100 {
        let st = acp_runner.status(&handle).await.unwrap();
        if st.state == RunnerState::Cancelled {
            final_status = Some(st);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let final_status = final_status.expect("AcpRunner must transition to RunnerState::Cancelled");
    assert!(!final_status.runnable);
    assert_eq!(
        final_status.reason.as_deref(),
        Some("ACP turn cancelled (stopReason=cancelled)")
    );

    daemon.runners.register(acp_runner);
    daemon.state.managed_runs.insert(
        run_id.clone(),
        ManagedRun {
            run_id: run_id.clone(),
            board,
            kind: RunKind::Worker,
            task_id: None,
            tasks: vec![],
            runner: "acp".to_owned(),
            native_id: Some(handle.native_id.clone()),
            agent_id: Some("antigravity:sess-reconcile-cancelled".parse().unwrap()),
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: Some(dir.path().to_path_buf()),
            branch: None,
            cost_units: 1,
            title: "reconcile stopReason=cancelled".to_owned(),
            started_at: now - TimeDelta::seconds(30),
            last_renewed_at: Some(now - TimeDelta::seconds(10)),
            lease_expires_at: Some(now + TimeDelta::minutes(2)),
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );

    daemon.renew_runs(now).await.unwrap();

    let path = format!("/v1/runs/{run_id}");
    let patches: Vec<serde_json::Value> = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "PATCH" && p == &path)
        .map(|(_, _, b)| b.clone())
        .collect();
    assert_eq!(
        patches.len(),
        1,
        "expected one terminal PATCH for {run_id}: {patches:?}"
    );
    assert_eq!(
        patches[0]["state"], "cancelled",
        "stopReason=cancelled must settle as RunState::Cancelled, not Succeeded: {:?}",
        patches[0]
    );
    assert_eq!(
        patches[0]["reason"].as_str(),
        Some("ACP turn cancelled (stopReason=cancelled)")
    );
    assert!(
        !daemon.state.managed_runs.contains_key(&run_id),
        "settled run must be removed from managed_runs"
    );
    let local_rec = daemon
        .db
        .get_local_run(run_id.as_str())
        .unwrap()
        .expect("local_run exists");
    assert_eq!(local_rec.state, LocalRunState::Cancelled);
}

#[tokio::test]
async fn backfill_missing_run_tokens_recovers_orphaned_acp_and_interactive_t3_runs() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-28T05:30:00Z".parse().unwrap();

    let orphan_id: RunId = "run-orphan-acp-1".parse().unwrap();
    let interactive_id: RunId = "run-interactive-deadbeef0001".parse().unwrap();
    let blind_id: RunId = "run-orphan-blind-1".parse().unwrap();
    let merge_id: RunId = "run-merge-det-1".parse().unwrap();

    // 1. Write local ACP transcript for the orphaned worker run.
    let transcript_dir = home.state_dir().join("transcripts");
    std::fs::create_dir_all(&transcript_dir).unwrap();
    std::fs::write(
        transcript_dir.join(format!("{orphan_id}.jsonl")),
        concat!(
            r#"{"dir":"agent","payload":{"id":2,"result":{"stopReason":"end_turn","usage":{"inputTokens":20000,"cachedReadTokens":50000,"outputTokens":1100,"thoughtTokens":250,"totalTokens":71350}}}}"#, "\n",
        ),
    )
    .unwrap();

    // 2. Write local T3 SQLite projection DB for the completed interactive T3 run.
    let t3_db = dir.path().join("statev2.sqlite");
    {
        let conn = rusqlite::Connection::open(&t3_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE orchestration_v2_projection_provider_turns (
                provider_turn_id TEXT PRIMARY KEY,
                thread_id TEXT NOT NULL,
                started_at TEXT,
                completed_at TEXT,
                payload_json TEXT NOT NULL
            );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO orchestration_v2_projection_provider_turns
             (provider_turn_id, thread_id, started_at, completed_at, payload_json)
             VALUES ('turn-1', 'thr-inter-1', '2026-11-28T05:05:00Z', '2026-11-28T05:15:00Z', ?1)",
            [r#"{"turnTokenUsage":{"inputTokens":64000,"cachedInputTokens":48000,"outputTokens":1800,"reasoningTokens":400}}"#],
        )
        .unwrap();
    }

    // Stub `GET /v1/runs` returning all 4 terminal runs on this device ("air").
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!([
                {
                    "id": orphan_id,
                    "board": "factory",
                    "task_id": "factory-1",
                    "kind": "worker",
                    "origin": "managed",
                    "device": "air",
                    "runner": "acp",
                    "state": "orphaned",
                    "cost_units": 2,
                    "outcome": { "quota_bucket": "antigravity/default" },
                    "created_at": "2026-11-28T04:50:00Z",
                    "started_at": "2026-11-28T04:51:00Z",
                    "ended_at": "2026-11-28T05:00:00Z",
                    "updated_at": "2026-11-28T05:00:00Z"
                },
                {
                    "id": interactive_id,
                    "board": "factory",
                    "kind": "interactive",
                    "origin": "interactive",
                    "device": "air",
                    "runner": "t3",
                    "agent_id": "t3:thr-inter-1",
                    "state": "succeeded",
                    "cost_units": 2,
                    "created_at": "2026-11-28T05:00:00Z",
                    "started_at": "2026-11-28T05:00:00Z",
                    "ended_at": "2026-11-28T05:20:00Z",
                    "updated_at": "2026-11-28T05:20:00Z"
                },
                {
                    "id": blind_id,
                    "board": "factory",
                    "kind": "worker",
                    "origin": "managed",
                    "device": "air",
                    "runner": "acp",
                    "state": "orphaned",
                    "cost_units": 2,
                    "created_at": "2026-11-28T04:00:00Z",
                    "started_at": "2026-11-28T04:01:00Z",
                    "ended_at": "2026-11-28T04:10:00Z",
                    "updated_at": "2026-11-28T04:10:00Z"
                },
                {
                    "id": merge_id,
                    "board": "factory",
                    "kind": "merge",
                    "origin": "managed",
                    "device": "air",
                    "runner": "deterministic",
                    "state": "succeeded",
                    "cost_units": 1,
                    "created_at": "2026-11-28T05:10:00Z",
                    "started_at": "2026-11-28T05:10:00Z",
                    "ended_at": "2026-11-28T05:11:00Z",
                    "updated_at": "2026-11-28T05:11:00Z"
                }
            ]),
        ),
    );
    for rid in [&orphan_id, &interactive_id] {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": rid,
                    "board": "factory",
                    "kind": "worker",
                    "origin": "managed",
                    "device": "air",
                    "runner": "acp",
                    "state": "orphaned",
                    "cost_units": 2,
                    "created_at": now.to_rfc3339(),
                    "updated_at": now.to_rfc3339()
                }),
            ),
        );
    }

    let mut daemon = srv
        .make_daemon(
            &home,
            Config::default(),
            UsageSource::Antigravity {
                cli_bin: None,
                snapshots: vec![],
            },
        )
        .with_t3_state_db_path(Some(t3_db))
        .with_antigravity_conversation_dirs(Vec::new());

    let count = daemon.backfill_missing_run_tokens(now).await;
    assert_eq!(
        count, 2,
        "must backfill both orphaned ACP run and interactive T3 run, skipping blind & deterministic runs"
    );
    // Second call is an idempotent no-op because checked runs are remembered.
    assert_eq!(daemon.backfill_missing_run_tokens(now).await, 0);

    let bodies = srv.bodies.lock().unwrap().clone();
    let orphan_patch = bodies
        .iter()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{orphan_id}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected PATCH for orphaned ACP run");
    assert_eq!(
        orphan_patch["outcome"],
        serde_json::json!({
            "quota_bucket": "antigravity/default",
            "tokens_in": 70_000,
            "cached_tokens": 50_000,
            "tokens_out": 1_100,
            "reasoning_tokens": 250,
            "warm_cache_hit": true,
        })
    );
    let inter_patch = bodies
        .iter()
        .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{interactive_id}"))
        .map(|(_, _, b)| b.clone())
        .expect("expected PATCH for interactive T3 run");
    assert_eq!(
        inter_patch["outcome"],
        serde_json::json!({
            "tokens_in": 64_000,
            "cached_tokens": 48_000,
            "tokens_out": 1_800,
            "reasoning_tokens": 400,
            "warm_cache_hit": true,
        })
    );
    assert!(
        !bodies
            .iter()
            .any(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{blind_id}")),
        "missing transcript must no-op cleanly without patching"
    );
    assert!(
        !bodies
            .iter()
            .any(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{merge_id}")),
        "deterministic merge runs must not be patched"
    );
}

#[tokio::test]
async fn backfill_missing_run_tokens_recovers_antigravity_t3_acp_meta_and_interactive_runs() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.state_dir().join("transcripts")).unwrap();
    let now: Timestamp = "2026-12-23T01:20:00Z".parse().unwrap();

    fn pb_varint(buf: &mut Vec<u8>, mut val: u64) {
        loop {
            let mut b = (val & 0x7f) as u8;
            val >>= 7;
            if val != 0 {
                b |= 0x80;
            }
            buf.push(b);
            if val == 0 {
                break;
            }
        }
    }
    fn pb_field_varint(buf: &mut Vec<u8>, field: u32, val: u64) {
        pb_varint(buf, u64::from(field) << 3);
        pb_varint(buf, val);
    }
    fn pb_field_bytes(buf: &mut Vec<u8>, field: u32, payload: &[u8]) {
        pb_varint(buf, (u64::from(field) << 3) | 2);
        pb_varint(buf, payload.len() as u64);
        buf.extend_from_slice(payload);
    }
    fn write_ag_conv_db(
        path: &Path,
        ts_secs: u64,
        uncached: u64,
        cached: u64,
        out: u64,
        reasoning: u64,
        key: &str,
    ) {
        let mut usage = Vec::new();
        pb_field_varint(&mut usage, 2, uncached);
        pb_field_varint(&mut usage, 3, out);
        pb_field_varint(&mut usage, 5, cached);
        pb_field_varint(&mut usage, 9, reasoning);
        pb_field_bytes(&mut usage, 11, key.as_bytes());
        let mut ts = Vec::new();
        pb_field_varint(&mut ts, 1, ts_secs);
        let mut step = Vec::new();
        pb_field_bytes(&mut step, 8, &ts);
        pb_field_bytes(&mut step, 9, &usage);
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute_batch("CREATE TABLE steps (idx INTEGER PRIMARY KEY, metadata BLOB);")
            .unwrap();
        conn.execute("INSERT INTO steps (idx, metadata) VALUES (0, ?1)", [step])
            .unwrap();
    }

    // 1. ACP run whose transcript only captured `update._meta.antigravity.turnUsage`.
    let acp_id = "run-ag-meta-1";
    std::fs::write(
        state::transcript_path(&home, acp_id),
        concat!(
            r#"{"dir":"agent","payload":{"method":"session/update","params":{"sessionId":"s-1","update":{"_meta":{"antigravity":{"turnUsage":{"cachedReadTokens":350000,"cachedWriteTokens":0,"inputTokens":100000,"outputTokens":7500,"thoughtTokens":5000,"totalTokens":457500}}},"sessionUpdate":"usage_update","size":1048576,"used":47000}}}}"#,
            "\n",
        ),
    )
    .unwrap();

    // 2. T3 worker run with `usageStatus: "unavailable"` backed by Antigravity conversation DB.
    let t3_worker_id = "run-t3-unavail-1";
    let t3_userdata = dir.path().join("t3-userdata");
    let t3_ag_dir = t3_userdata
        .join("providers")
        .join("antigravity")
        .join("profile-a")
        .join("antigravity-acp")
        .join("conversations");
    std::fs::create_dir_all(&t3_ag_dir).unwrap();
    let t3_conv_id = "b01677de-c5b3-4753-8862-008b198c5969";
    let t3_ts: Timestamp = "2026-12-23T01:00:00Z".parse().unwrap();
    write_ag_conv_db(
        &t3_ag_dir.join(format!("{t3_conv_id}.db")),
        t3_ts.timestamp() as u64,
        200_000,
        1_800_000,
        12_000,
        8_000,
        "k-t3-1",
    );
    let t3_db = t3_userdata.join("statev2.sqlite");
    {
        let conn = rusqlite::Connection::open(&t3_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE orchestration_v2_projection_provider_turns (
                provider_turn_id TEXT PRIMARY KEY,
                thread_id TEXT NOT NULL,
                started_at TEXT,
                completed_at TEXT,
                payload_json TEXT NOT NULL
            );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO orchestration_v2_projection_provider_turns
             (provider_turn_id, thread_id, started_at, completed_at, payload_json)
             VALUES ('turn-1', 'mcp:thr-worker-1', '2026-12-23T00:55:00Z', '2026-12-23T01:05:00Z', ?1)",
            [format!(
                r#"{{"nativeTurnRef":{{"driver":"antigravity","nativeId":"{t3_conv_id}:turn:1"}},"turnTokenUsage":{{"usageStatus":"unavailable"}}}}"#
            )],
        )
        .unwrap();
    }

    // 3. Standalone Antigravity interactive run backed by `~/.gemini/antigravity-cli/conversations`.
    let ag_inter_id = "run-interactive-ag-1";
    let standalone_ag_dir = dir.path().join("antigravity-cli-convs");
    std::fs::create_dir_all(&standalone_ag_dir).unwrap();
    let standalone_conv_id = "b22c7f40-aea7-4d42-bec0-3cec62933706";
    write_ag_conv_db(
        &standalone_ag_dir.join(format!("{standalone_conv_id}.db")),
        t3_ts.timestamp() as u64,
        50_000,
        250_000,
        2_000,
        900,
        "k-ag-1",
    );

    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!([
                {
                    "id": acp_id,
                    "board": "agent-board",
                    "task_id": "agent-board-922",
                    "kind": "review",
                    "origin": "managed",
                    "device": "air",
                    "runner": "acp",
                    "state": "succeeded",
                    "cost_units": 2,
                    "created_at": "2026-12-23T00:50:00Z",
                    "started_at": "2026-12-23T00:50:00Z",
                    "ended_at": "2026-12-23T00:55:00Z",
                    "updated_at": "2026-12-23T00:55:00Z"
                },
                {
                    "id": t3_worker_id,
                    "board": "agent-board",
                    "task_id": "agent-board-961",
                    "kind": "worker",
                    "origin": "managed",
                    "device": "air",
                    "runner": "t3",
                    "agent_id": "t3:mcp:thr-worker-1",
                    "state": "succeeded",
                    "cost_units": 2,
                    "created_at": "2026-12-23T00:54:00Z",
                    "started_at": "2026-12-23T00:55:00Z",
                    "ended_at": "2026-12-23T01:06:00Z",
                    "updated_at": "2026-12-23T01:06:00Z"
                },
                {
                    "id": ag_inter_id,
                    "kind": "interactive",
                    "origin": "interactive",
                    "device": "air",
                    "runner": "antigravity",
                    "agent_id": format!("antigravity:{standalone_conv_id}"),
                    "state": "succeeded",
                    "cost_units": 2,
                    "created_at": "2026-12-23T00:55:00Z",
                    "started_at": "2026-12-23T00:55:00Z",
                    "ended_at": "2026-12-23T01:05:00Z",
                    "updated_at": "2026-12-23T01:05:00Z"
                }
            ]),
        ),
    );
    for rid in [acp_id, t3_worker_id, ag_inter_id] {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": rid,
                    "kind": "worker",
                    "origin": "managed",
                    "device": "air",
                    "runner": "t3",
                    "state": "succeeded",
                    "cost_units": 2,
                    "created_at": now.to_rfc3339(),
                    "updated_at": now.to_rfc3339()
                }),
            ),
        );
    }

    let mut daemon = srv
        .make_daemon(
            &home,
            Config::default(),
            UsageSource::Antigravity {
                cli_bin: None,
                snapshots: vec![],
            },
        )
        .with_t3_state_db_path(Some(t3_db))
        .with_antigravity_conversation_dirs(vec![standalone_ag_dir]);

    assert_eq!(daemon.backfill_missing_run_tokens(now).await, 3);

    let bodies = srv.bodies.lock().unwrap().clone();
    let outcome_for = |rid: &str| {
        bodies
            .iter()
            .find(|(m, p, _)| m == "PATCH" && p == &format!("/v1/runs/{rid}"))
            .map(|(_, _, b)| b["outcome"].clone())
            .unwrap_or_else(|| panic!("expected PATCH for {rid}"))
    };
    assert_eq!(
        outcome_for(acp_id),
        serde_json::json!({
            "tokens_in": 450_000,
            "cached_tokens": 350_000,
            "tokens_out": 7_500,
            "reasoning_tokens": 5_000,
            "warm_cache_hit": true,
        })
    );
    assert_eq!(
        outcome_for(t3_worker_id),
        serde_json::json!({
            "tokens_in": 2_000_000,
            "cached_tokens": 1_800_000,
            "tokens_out": 12_000,
            "reasoning_tokens": 8_000,
            "warm_cache_hit": true,
        })
    );
    assert_eq!(
        outcome_for(ag_inter_id),
        serde_json::json!({
            "tokens_in": 300_000,
            "cached_tokens": 250_000,
            "tokens_out": 2_000,
            "reasoning_tokens": 900,
            "warm_cache_hit": true,
        })
    );
}

#[test]
fn dispatch_runtime_maps_configured_provider() {
    let mut cfg = Config::default();
    assert_eq!(Daemon::runtime_for_config(&cfg), Runtime::Script);

    // Unrecognized provider falls back to neutral Runtime::Script, never Runtime::Claude.
    cfg.thread_model = Some(crate::config::ThreadModel {
        provider: "custom-runner".into(),
        model: "default".into(),
        options: BTreeMap::new(),
    });
    assert_eq!(Daemon::runtime_for_config(&cfg), Runtime::Script);
    cfg.thread_model = None;

    // Judge-only host with `[judge_model] provider = "antigravity"` and no `[thread_model]`.
    cfg.judge_model = Some(crate::config::ThreadModel {
        provider: "antigravity".into(),
        model: "gemini-4-neon".into(),
        options: BTreeMap::new(),
    });
    assert_eq!(Daemon::runtime_for_config(&cfg), Runtime::Antigravity);

    // `[thread_model]` takes precedence over `[judge_model]`.
    cfg.thread_model = Some(crate::config::ThreadModel {
        provider: "codex".into(),
        model: "gpt-5".into(),
        options: BTreeMap::new(),
    });
    assert_eq!(Daemon::runtime_for_config(&cfg), Runtime::Codex);

    cfg.thread_model = Some(crate::config::ThreadModel {
        provider: "opencode".into(),
        model: "default".into(),
        options: BTreeMap::new(),
    });
    assert_eq!(Daemon::runtime_for_config(&cfg), Runtime::Opencode);

    cfg.thread_model = Some(crate::config::ThreadModel {
        provider: "claudeAgent".into(),
        model: "claude-sonnet".into(),
        options: BTreeMap::new(),
    });
    assert_eq!(Daemon::runtime_for_config(&cfg), Runtime::Claude);

    // ACP-only fallback respects `acp_runner.model` and requires a resolvable binary.
    let mut acp_cfg = Config {
        acp_runner: Some(crate::config::AcpRunnerConfig {
            bin: Some(PathBuf::from("/bin/sh")),
            model: Some("claude-sonnet".into()),
            ..Default::default()
        }),
        ..Config::default()
    };
    assert_eq!(Daemon::runtime_for_config(&acp_cfg), Runtime::Claude);
    acp_cfg.acp_runner.as_mut().unwrap().model = Some("gemini-4-neon".into());
    assert_eq!(Daemon::runtime_for_config(&acp_cfg), Runtime::Antigravity);
}

#[test]
fn weighted_capacity_treats_reserve_runs_as_interactive_headroom_floor() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-12-22T15:00:00Z".parse().unwrap();
    let cfg = Config {
        server: Some("http://127.0.0.1:1".to_owned()),
        device: Some("test-mac".parse().unwrap()),
        weight_units: Some(8),
        reserve_runs: Some(1),
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None));
    let make_managed = |id: &str, units: u32| ManagedRun {
        run_id: id.parse().unwrap(),
        board: "agent-board".parse().unwrap(),
        kind: RunKind::Worker,
        task_id: None,
        tasks: vec![],
        runner: "acp".to_owned(),
        native_id: Some(format!("acp-{id}")),
        agent_id: None,
        repo: None,
        project: None,
        worktree_id: None,
        worktree_path: None,
        branch: None,
        cost_units: units,
        title: format!("worker {id}"),
        started_at: now,
        last_renewed_at: None,
        lease_expires_at: Some(now + TimeDelta::minutes(3)),
        noted: false,
        waiting_external: false,
        last_event_seq: 0,
    };

    // 1. Idle (0 managed, 0 interactive): 8 - 0 - max(0, 2) = 6 free.
    daemon.running = Some(device::Running::default());
    daemon.sync_resource_ledger(now);
    assert_eq!(daemon.free_units_for_claim(), 6);
    assert_eq!(daemon.build_heartbeat_at(now).free_units, Some(6));
    assert!(!daemon.weighted_full(6));
    assert!(daemon.weighted_full(7));

    // 2. Measured baseline: 3 interactive T3 turns (6u), 0 managed => 2 free (NOT 0).
    daemon.running = Some(device::Running {
        threads: ["int-1", "int-2", "int-3"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        unread: Vec::new(),
        holds: Vec::new(),
    });
    daemon.sync_resource_ledger(now);
    assert_eq!(daemon.free_units_for_claim(), 2);
    assert_eq!(daemon.build_heartbeat_at(now).free_units, Some(2));
    assert!(!daemon.weighted_full(2));
    assert!(daemon.weighted_full(4));
    let (max_units, load_text) = daemon.weighted_load(4);
    assert_eq!(max_units, 8);
    assert!(
        load_text.contains("6 of 8 weight units active")
            && load_text.contains("0 managed")
            && load_text.contains("6 interactive")
            && load_text.contains("2 reserved")
            && load_text.contains("2 free")
            && load_text.contains("need 4"),
        "unexpected weighted_load text: {load_text}"
    );

    // 3. 1 managed standard run (2u) + 1 interactive (2u) => 8 - 2 - max(2, 2) = 4 free.
    let r1 = make_managed("run-m1", 2);
    daemon.state.managed_runs.insert(r1.run_id.clone(), r1);
    daemon.running = Some(device::Running {
        threads: ["int-1".to_owned()].into_iter().collect(),
        unread: Vec::new(),
        holds: Vec::new(),
    });
    daemon.sync_resource_ledger(now);
    assert_eq!(daemon.free_units_for_claim(), 4);
    assert_eq!(daemon.build_heartbeat_at(now).free_units, Some(4));
    assert!(!daemon.weighted_full(4));
    assert!(daemon.weighted_full(5));

    // 4. 3 managed standard runs (6u) + 0 interactive => 8 - 6 - max(0, 2) = 0 free
    //    (interactive floor still reserves 2u headroom when no interactive turn is active).
    let r2 = make_managed("run-m2", 2);
    let r3 = make_managed("run-m3", 2);
    daemon.state.managed_runs.insert(r2.run_id.clone(), r2);
    daemon.state.managed_runs.insert(r3.run_id.clone(), r3);
    daemon.running = Some(device::Running::default());
    daemon.sync_resource_ledger(now);
    assert_eq!(daemon.free_units_for_claim(), 0);
    assert_eq!(daemon.build_heartbeat_at(now).free_units, Some(0));
    assert!(daemon.weighted_full(1));

    // 5. Setting reserve_runs = 0 removes the floor => 8 - 6 - 0 = 2 free.
    daemon.ctx.config.reserve_runs = Some(0);
    assert_eq!(daemon.free_units_for_claim(), 2);
    assert_eq!(daemon.build_heartbeat_at(now).free_units, Some(2));
    assert!(!daemon.weighted_full(2));
}

#[tokio::test]
async fn sync_resource_ledger_preserves_bg_merges_capacity_until_finished() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-12-22T15:00:00Z".parse().unwrap();
    let cfg = Config {
        server: Some("http://127.0.0.1:1".to_owned()),
        device: Some("test-mac".parse().unwrap()),
        weight_units: Some(8),
        reserve_runs: Some(1),
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None));
    daemon.running = Some(device::Running::default());

    // Baseline: 8 total - 0 managed - 2 reserved = 6 free.
    daemon.sync_resource_ledger(now);
    assert_eq!(daemon.free_units_for_claim(), 6);

    // Add two in-flight background merges (cost_units = 1 and cost_units = 3).
    let run_1: RunId = "run-bg-deploy-1".parse().unwrap();
    let task_1: TaskId = "agent-board-101".parse().unwrap();
    let (tx_1, rx_1) = tokio::sync::oneshot::channel::<()>();
    let handle_1 = tokio::spawn(async move {
        let _ = rx_1.await;
        BgMergeResult {
            local_state: LocalRunState::Finished,
            check_self_restart: false,
            pending_sync: None,
            gh_auth_error: None,
        }
    });
    daemon.bg_merges.insert(
        run_1.clone(),
        BgMergeEntry {
            task_id: task_1,
            cost_units: 1,
            handle: handle_1,
        },
    );

    let run_2: RunId = "run-bg-deploy-2".parse().unwrap();
    let task_2: TaskId = "agent-board-102".parse().unwrap();
    let (tx_2, rx_2) = tokio::sync::oneshot::channel::<()>();
    let handle_2 = tokio::spawn(async move {
        let _ = rx_2.await;
        BgMergeResult {
            local_state: LocalRunState::Finished,
            check_self_restart: false,
            pending_sync: None,
            gh_auth_error: None,
        }
    });
    daemon.bg_merges.insert(
        run_2.clone(),
        BgMergeEntry {
            task_id: task_2,
            cost_units: 3,
            handle: handle_2,
        },
    );

    // sync_resource_ledger must emit ResourceOrigin::Managed entries for both bg_merges
    // with their recorded cost_units and preserve them across repeated syncs.
    for tick in 0..2 {
        daemon.sync_resource_ledger(now + TimeDelta::seconds(tick));
        let entries = daemon.db().list_resources().unwrap();
        assert_eq!(
            entries.len(),
            2,
            "expected 2 bg_merges entries: {entries:?}"
        );
        assert!(
            entries.iter().any(|e| {
                e.entry_id == format!("run:{run_1}")
                    && e.origin == ResourceOrigin::Managed
                    && e.agent_id.is_none()
                    && e.run_id.as_deref() == Some(run_1.as_str())
                    && e.cost_units == 1
            }),
            "missing or mismatched run_1 entry: {entries:?}"
        );
        assert!(
            entries.iter().any(|e| {
                e.entry_id == format!("run:{run_2}")
                    && e.origin == ResourceOrigin::Managed
                    && e.agent_id.is_none()
                    && e.run_id.as_deref() == Some(run_2.as_str())
                    && e.cost_units == 3
            }),
            "missing or mismatched run_2 entry: {entries:?}"
        );
        // 8 total - (1 + 3) managed - 2 reserved = 2 free.
        assert_eq!(daemon.free_units_for_claim(), 2);
        assert_eq!(daemon.build_heartbeat_at(now).free_units, Some(2));
    }

    // Complete run_1 while run_2 stays in flight; renew_runs frees only run_1.
    let _ = tx_1.send(());
    for _ in 0..100 {
        if daemon
            .bg_merges
            .get(&run_1)
            .is_some_and(|bg| bg.handle.is_finished())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    daemon
        .renew_runs(now + TimeDelta::seconds(5))
        .await
        .unwrap();
    assert!(!daemon.bg_merges.contains_key(&run_1));
    assert!(daemon.bg_merges.contains_key(&run_2));
    let entries_after_1 = daemon.db().list_resources().unwrap();
    assert_eq!(entries_after_1.len(), 1);
    assert_eq!(entries_after_1[0].entry_id, format!("run:{run_2}"));
    assert_eq!(entries_after_1[0].cost_units, 3);
    // 8 total - 3 managed - 2 reserved = 3 free.
    assert_eq!(daemon.free_units_for_claim(), 3);

    // Complete run_2; renew_runs frees all capacity back to 6 free.
    let _ = tx_2.send(());
    for _ in 0..100 {
        if daemon
            .bg_merges
            .get(&run_2)
            .is_some_and(|bg| bg.handle.is_finished())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    daemon
        .renew_runs(now + TimeDelta::seconds(10))
        .await
        .unwrap();
    assert!(daemon.bg_merges.is_empty());
    assert!(daemon.db().list_resources().unwrap().is_empty());
    assert_eq!(daemon.free_units_for_claim(), 6);
    assert_eq!(daemon.build_heartbeat_at(now).free_units, Some(6));
}

#[tokio::test]
async fn renew_runs_renews_healthy_runs_in_parallel_when_one_run_stalls() {
    use tokio::sync::Notify;

    struct StallingStatusRunner {
        stalled_native: String,
        stall_entered: Arc<Notify>,
        release_stall: Arc<Notify>,
    }

    impl Runner for StallingStatusRunner {
        fn kind(&self) -> &'static str {
            "acp"
        }
        fn spawn<'a>(
            &'a self,
            _spec: &'a RunSpec,
            _workdir: &'a Path,
        ) -> BoxFuture<'a, Result<RunHandle>> {
            Box::pin(async { anyhow::bail!("unused") })
        }
        fn send<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _msg: &'a SteerMessage,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn status<'a>(&'a self, handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
            let stalled = handle.native_id == self.stalled_native;
            let entered = Arc::clone(&self.stall_entered);
            let release = Arc::clone(&self.release_stall);
            Box::pin(async move {
                if stalled {
                    entered.notify_one();
                    release.notified().await;
                }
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
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn poll_events<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _after_seq: u64,
        ) -> BoxFuture<'a, Result<Vec<crate::runner::RunEvent>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn close<'a>(&'a self, _handle: &'a RunHandle) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let srv = UsageStubServer::start().await;
    let t0: Timestamp = "2026-12-22T20:00:00Z".parse().unwrap();
    let t1 = t0 + TimeDelta::seconds(30);
    let run_a: RunId = "run-par-a-stalled".parse().unwrap();
    let run_b: RunId = "run-par-b-fast".parse().unwrap();
    let board_slug: BoardSlug = "agent-board".parse().unwrap();

    for rid in [&run_a, &run_b] {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": rid,
                    "board": board_slug,
                    "task_id": null,
                    "kind": "worker",
                    "origin": "managed",
                    "device": "test-mac",
                    "runner": "acp",
                    "agent_id": null,
                    "state": "running",
                    "lease_expires_at": (t1 + TimeDelta::seconds(180)).to_rfc3339(),
                    "cost_units": 2,
                    "created_at": t0.to_rfc3339(),
                    "updated_at": t1.to_rfc3339(),
                    "transcript_uri": null,
                    "transcript_sha256": null,
                }),
            ),
        );
    }

    let stall_entered = Arc::new(Notify::new());
    let release_stall = Arc::new(Notify::new());
    let runner = Arc::new(StallingStatusRunner {
        stalled_native: "sess-a".to_owned(),
        stall_entered: Arc::clone(&stall_entered),
        release_stall: Arc::clone(&release_stall),
    });

    let home = Home::at(dir.path().join("home"));
    let mut daemon = srv
        .make_daemon(&home, Config::default(), UsageSource::Server)
        .with_clock(Arc::new(move || t1));
    daemon.runners = RunnerRegistry::new().with_runner(runner as Arc<dyn Runner>);
    daemon.timing.thread_check = Duration::from_secs(5);

    for (rid, native) in [(&run_a, "sess-a"), (&run_b, "sess-b")] {
        daemon.state.managed_runs.insert(
            rid.clone(),
            ManagedRun {
                run_id: rid.clone(),
                board: board_slug.clone(),
                kind: RunKind::Worker,
                task_id: None,
                tasks: Vec::new(),
                runner: "acp".to_owned(),
                native_id: Some(native.to_owned()),
                agent_id: None,
                repo: None,
                project: None,
                worktree_id: None,
                worktree_path: None,
                branch: None,
                cost_units: 2,
                title: rid.to_string(),
                started_at: t0,
                last_renewed_at: None,
                lease_expires_at: None,
                noted: false,
                waiting_external: false,
                last_event_seq: 0,
            },
        );
    }

    let srv_requests = Arc::clone(&srv.requests);
    let release_clone = Arc::clone(&release_stall);
    let fast_path = format!("/v1/runs/{run_b}");
    let unblocker = tokio::spawn(async move {
        // Wait until the stalled run enters `status()`, then verify the fast run ALREADY
        // renewed its lease on the server while `run_a` is still stalled!
        stall_entered.notified().await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let renewed_b = srv_requests
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p)| m == "PATCH" && p == &fast_path);
            if renewed_b {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "fast run must renew concurrently while stalled run is still blocked"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        release_clone.notify_one();
    });

    daemon.renew_runs(t1).await.unwrap();
    unblocker.await.unwrap();
    assert_eq!(daemon.state.managed_runs[&run_a].last_renewed_at, Some(t1));
    assert_eq!(daemon.state.managed_runs[&run_b].last_renewed_at, Some(t1));
}

#[tokio::test]
async fn prune_local_transcripts_respects_active_pending_archived_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;
    let mut daemon = srv.make_daemon(&home, Config::default(), UsageSource::Server);

    let transcript_dir = home.state_dir().join("transcripts");
    std::fs::create_dir_all(&transcript_dir).unwrap();
    for name in [
        "run-active",
        "run-pending-upload",
        "run-archived",
        "run-unarchived",
    ] {
        std::fs::write(transcript_dir.join(format!("{name}.jsonl")), "{}\n").unwrap();
    }

    // Active run in managed_runs.
    let active_id: RunId = "run-active".parse().unwrap();
    let now_disk = chrono::DateTime::<chrono::Utc>::from(
        std::fs::metadata(transcript_dir.join("run-active.jsonl"))
            .unwrap()
            .modified()
            .unwrap(),
    );
    daemon.state.managed_runs.insert(
        active_id.clone(),
        ManagedRun {
            run_id: active_id,
            board: "agent-board".parse().unwrap(),
            kind: RunKind::Worker,
            task_id: None,
            tasks: Vec::new(),
            runner: "acp".to_owned(),
            native_id: Some("sess-active".to_owned()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "active".to_owned(),
            started_at: now_disk,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );
    // Pending upload in telemetry_outbox.
    let pending_job = TranscriptArchiveJob {
        run_id: "run-pending-upload".parse().unwrap(),
        board: Some("agent-board".parse().unwrap()),
        file: transcript_dir.join("run-pending-upload.jsonl"),
        sha256: "deadbeef".to_owned(),
        uploaded_uri: None,
    };
    daemon
        .db
        .enqueue_telemetry(
            TELEMETRY_KIND_TRANSCRIPT_ARCHIVE,
            &serde_json::to_string(&pending_job).unwrap(),
            now_disk,
        )
        .unwrap();
    // Already archived run.
    daemon
        .archived_transcripts
        .lock()
        .unwrap()
        .insert("run-archived".to_owned());

    // 2 hours later: archived transcript is pruned past 1h grace; others survive.
    let pruned_2h = daemon.prune_local_transcripts(now_disk + TimeDelta::hours(2));
    assert_eq!(pruned_2h, 1);
    assert!(!transcript_dir.join("run-archived.jsonl").exists());
    assert!(
        !daemon
            .archived_transcripts
            .lock()
            .unwrap()
            .contains("run-archived")
    );
    assert!(transcript_dir.join("run-unarchived.jsonl").exists());
    assert!(transcript_dir.join("run-active.jsonl").exists());
    assert!(transcript_dir.join("run-pending-upload.jsonl").exists());

    // 15 days later: unarchived transcript is pruned; active & pending upload stay protected.
    let pruned_15d = daemon.prune_local_transcripts(now_disk + TimeDelta::days(15));
    assert_eq!(pruned_15d, 1);
    assert!(!transcript_dir.join("run-unarchived.jsonl").exists());
    assert!(transcript_dir.join("run-active.jsonl").exists());
    assert!(transcript_dir.join("run-pending-upload.jsonl").exists());
}

#[tokio::test]
async fn daemon_loops_deduplicate_unreachable_warns_resume_on_recovery_and_keep_server_error_warns()
{
    use axum::{
        Router,
        routing::{get, put},
    };
    use reachability::test_capture::LogCapture;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing::Level;
    use tracing::instrument::WithSubscriber as _;

    // Controllable mock server that can return 200 OK or 500 ServerError.
    let fail_500 = Arc::new(AtomicBool::new(false));
    let wakes_hits = Arc::new(AtomicUsize::new(0));
    let hb_hits = Arc::new(AtomicUsize::new(0));
    let boards_hits = Arc::new(AtomicUsize::new(0));

    let f_wakes = Arc::clone(&fail_500);
    let c_wakes = Arc::clone(&wakes_hits);
    let f_hb = Arc::clone(&fail_500);
    let c_hb = Arc::clone(&hb_hits);
    let f_boards = Arc::clone(&fail_500);
    let c_boards = Arc::clone(&boards_hits);

    let app = Router::new()
        .route(
            "/v1/devices/{device}/wakes",
            get(move || {
                let f = Arc::clone(&f_wakes);
                let c = Arc::clone(&c_wakes);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    if f.load(Ordering::SeqCst) {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            axum::Json(serde_json::json!({
                                "code": "internal",
                                "message": "wakes db error"
                            })),
                        )
                    } else {
                        (StatusCode::OK, axum::Json(serde_json::json!([])))
                    }
                }
            }),
        )
        .route(
            "/v1/devices/{device}/heartbeat",
            put(move || {
                let f = Arc::clone(&f_hb);
                let c = Arc::clone(&c_hb);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    if f.load(Ordering::SeqCst) {
                        (
                            StatusCode::UNAUTHORIZED,
                            axum::Json(serde_json::json!({
                                "code": "unauthorized",
                                "message": "bad token"
                            })),
                        )
                    } else {
                        let entry = serde_json::json!({
                            "name": "test-mac",
                            "online": true,
                            "status": "online",
                            "last_seen": "2026-12-24T00:00:00Z",
                            "role": "worker"
                        });
                        (StatusCode::OK, axum::Json(entry))
                    }
                }
            }),
        )
        .route(
            "/v1/boards",
            get(move || {
                let f = Arc::clone(&f_boards);
                let c = Arc::clone(&c_boards);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    if f.load(Ordering::SeqCst) {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            axum::Json(serde_json::json!({
                                "code": "internal",
                                "message": "boards query failed"
                            })),
                        )
                    } else {
                        (StatusCode::OK, axum::Json(serde_json::json!([])))
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ok_url = format!("http://{}", listener.local_addr().unwrap());
    let srv_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let cfg = Config {
        server: Some(closed_url.clone()),
        device: Some("test-mac".parse().unwrap()),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };

    let t0: Timestamp = "2026-12-24T00:00:00Z".parse().unwrap();
    let fake_now = Arc::new(Mutex::new(t0));
    let clock_ref = Arc::clone(&fake_now);
    let clock: Clock = Arc::new(move || *clock_ref.lock().unwrap());

    let unreachable_client = Client::new(
        &closed_url,
        "tok".into(),
        None,
        Some(Duration::from_secs(2)),
    )
    .unwrap();
    let ok_client = Client::new(&ok_url, "tok".into(), None, Some(Duration::from_secs(2))).unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client: unreachable_client,
    };
    let reach = Arc::new(ServerReachability::new().with_clock(Arc::clone(&clock)));
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None))
        .with_clock(Arc::clone(&clock))
        .with_reachability(Arc::clone(&reach));
    // Avoid spawning real `t3` subprocesses during heartbeat tests.
    daemon.runners = RunnerRegistry::new();

    let (capture, subscriber) = LogCapture::new();
    async {
        // Simulate 35 minutes of offline ticks across flush (every 3s), heartbeat (30s),
        // and reconcile (60s): 700 flush ticks, 70 heartbeat ticks, 35 reconcile ticks.
        for sec in (0..=2_100i64).step_by(3) {
            let now = t0 + TimeDelta::seconds(sec);
            *fake_now.lock().unwrap() = now;
            daemon.flush(now).await;
            if sec % 30 == 0 {
                daemon.heartbeat_logged(now).await;
            }
            if sec % 60 == 0 {
                daemon.reconcile_logged().await;
            }
        }
    }
    .with_subscriber(subscriber)
    .await;

    let warns = capture.messages_at(Level::WARN);
    // 35 minutes with 15-minute summary interval => 1 initial WARN + 2 periodic summary WARNs.
    assert_eq!(
        warns.len(),
        3,
        "35m unreachable burst across 3 loops must emit 1 initial + 2 summary WARNs, got {}: {warns:?}",
        warns.len()
    );
    assert!(
        warns[1].contains("still unreachable for")
            && warns[1].contains("unreachable failures suppressed"),
        "{}",
        warns[1]
    );
    assert!(reach.is_unreachable());

    // Connectivity returns: swap client to the live server. Even though all 3 loops were
    // mid-backoff, calling one loop after its backoff expires (or any recovery) immediately
    // logs 1 INFO and restores normal cadence for ALL loops!
    daemon.ctx.client = ok_client;
    let t_recover = t0 + TimeDelta::seconds(2_400);
    *fake_now.lock().unwrap() = t_recover;

    let (rec_capture, rec_subscriber) = LogCapture::new();
    async {
        // Reconcile recovers first -> logs 1 INFO and resets StickyWakes & Heartbeat backoff!
        daemon.reconcile_logged().await;
        // Immediately on the very same second, flush & heartbeat must NOT be skipped!
        daemon.flush(t_recover).await;
        daemon.heartbeat_logged(t_recover).await;
        // Next normal tick 3s later also runs immediately.
        let t_next = t_recover + TimeDelta::seconds(3);
        *fake_now.lock().unwrap() = t_next;
        daemon.flush(t_next).await;
    }
    .with_subscriber(rec_subscriber)
    .await;

    assert!(!reach.is_unreachable());
    let rec_infos = rec_capture.messages_at(Level::INFO);
    assert_eq!(
        rec_infos.len(),
        1,
        "expected 1 recovery INFO: {rec_infos:?}"
    );
    assert!(
        rec_infos[0].contains("board server reachable again"),
        "{}",
        rec_infos[0]
    );
    assert_eq!(boards_hits.load(Ordering::SeqCst), 1);
    assert_eq!(wakes_hits.load(Ordering::SeqCst), 2);
    assert_eq!(hb_hits.load(Ordering::SeqCst), 1);

    // Non-unreachable errors (HTTP 500 / 401 ServerError): EVERY call emits WARN without
    // suppression and without backing off!
    fail_500.store(true, Ordering::SeqCst);
    let (err_capture, err_subscriber) = LogCapture::new();
    async {
        for i in 1..=3i64 {
            let now = t_recover + TimeDelta::seconds(10 + i * 3);
            *fake_now.lock().unwrap() = now;
            daemon.flush(now).await;
            daemon.heartbeat_logged(now).await;
            daemon.reconcile_logged().await;
        }
    }
    .with_subscriber(err_subscriber)
    .await;

    assert!(!reach.is_unreachable());
    let err_warns = err_capture.messages_at(Level::WARN);
    assert_eq!(
        err_warns.len(),
        9,
        "3 iterations x 3 loops of HTTP 401/500 must emit all 9 WARNs unsuppressed: {err_warns:?}"
    );

    srv_task.abort();
}

#[tokio::test]
async fn follow_event_stream_deduplicates_unreachable_warns_wakes_on_recovery_and_keeps_500_warns()
{
    use axum::{Router, routing::get};
    use reachability::{ReachabilityPolicy, test_capture::LogCapture};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing::Level;
    use tracing::instrument::WithSubscriber as _;

    // 1. Unreachable burst in `follow`: emits bounded WARN count and wakes immediately from
    //    its long unreachable reopen sleep when `record_reachable` fires.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let cfg = Config {
        server: Some(closed_url.clone()),
        device: Some("test-mac".parse().unwrap()),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };

    let policy = ReachabilityPolicy {
        summary_every: Duration::from_secs(600),
        max_backoff: Duration::from_secs(10),
        event_stream_max_backoff: Duration::from_secs(10),
    };
    let reach = Arc::new(ServerReachability::with_policy(policy));
    let client = Client::new(
        &closed_url,
        "tok".into(),
        None,
        Some(Duration::from_secs(2)),
    )
    .unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None)).with_reachability(Arc::clone(&reach));
    daemon.runners = RunnerRegistry::new();
    daemon.timing = Timing {
        reconcile_every: Duration::from_secs(60),
        local_interactive_sync_every: Duration::from_secs(60),
        flush_every: Duration::from_secs(60),
        heartbeat_every: Duration::from_secs(60),
        reconnect_first: Duration::from_millis(15),
        stop_budget: Duration::from_millis(200),
        ..Timing::default()
    };

    let (capture, subscriber) = LogCapture::new();
    let (stopper, mut shutdown) = Shutdown::manual();
    let follow_fut = async { daemon.follow(&mut shutdown).await }.with_subscriber(subscriber);
    let driver_fut = async {
        // Wait for initial WARN + multiple suppressed DEBUGs (15ms + 30ms + 60ms -> next 120ms+).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while capture.count_level(Level::DEBUG) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for suppressed follow unreachable events: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            capture.count_level(Level::WARN),
            1,
            "follow unreachable burst must emit only 1 initial WARN: {:?}",
            capture.messages_at(Level::WARN)
        );

        // Trigger recovery from another loop: `follow` must break out of its reopen sleep
        // promptly and attempt reconnect (emitting a new initial WARN against the closed port).
        assert!(reach.record_reachable(ReachabilityLoop::DeviceRpc, reach.now()));
        let wake_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while capture.count_level(Level::WARN) < 2 {
            assert!(
                tokio::time::Instant::now() < wake_deadline,
                "follow did not wake promptly after recovery: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stopper.stop();
    };
    let (follow_res, ()) = tokio::join!(follow_fut, driver_fut);
    follow_res.unwrap();

    // 2. Non-unreachable HTTP 500 on `/v1/events`: every reconnect attempt logs WARN without
    //    suppression.
    let event_hits = Arc::new(AtomicUsize::new(0));
    let event_hits_srv = Arc::clone(&event_hits);
    let app = Router::new()
        .route(
            "/v1/events",
            get(move || {
                let c = Arc::clone(&event_hits_srv);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        axum::Json(serde_json::json!({
                            "code": "internal",
                            "message": "sse broken"
                        })),
                    )
                }
            }),
        )
        .route(
            "/v1/boards",
            get(|| async { (StatusCode::OK, axum::Json(serde_json::json!([]))) }),
        )
        .route(
            "/v1/devices/{device}/heartbeat",
            axum::routing::put(|| async {
                (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({
                        "name": "test-mac",
                        "online": true,
                        "status": "online",
                        "last_seen": "2026-12-24T00:00:00Z",
                        "role": "worker"
                    })),
                )
            }),
        )
        .route(
            "/v1/devices/{device}/wakes",
            get(|| async { (StatusCode::OK, axum::Json(serde_json::json!([]))) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let dir500 = tempfile::tempdir().unwrap();
    let home500 = Home::at(dir500.path().join("home"));
    let cfg500 = Config {
        server: Some(format!("http://{addr}")),
        device: Some("test-mac".parse().unwrap()),
        ..Config::default()
    };
    let reach500 = Arc::new(ServerReachability::with_policy(policy));
    let client500 = Client::new(
        &format!("http://{addr}"),
        "tok".into(),
        None,
        Some(Duration::from_secs(2)),
    )
    .unwrap();
    let ctx500 = Ctx {
        home: home500,
        config: cfg500,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client: client500,
    };
    let mut daemon500 =
        Daemon::new(ctx500, T3Cli::locate(None)).with_reachability(Arc::clone(&reach500));
    daemon500.runners = RunnerRegistry::new();
    daemon500.timing = Timing {
        reconcile_every: Duration::from_secs(60),
        local_interactive_sync_every: Duration::from_secs(60),
        flush_every: Duration::from_secs(60),
        heartbeat_every: Duration::from_secs(60),
        reconnect_first: Duration::from_millis(10),
        stop_budget: Duration::from_millis(200),
        ..Timing::default()
    };

    let (capture500, subscriber500) = LogCapture::new();
    let (stopper500, mut shutdown500) = Shutdown::manual();
    let follow500_fut =
        async { daemon500.follow(&mut shutdown500).await }.with_subscriber(subscriber500);
    let driver500_fut = async {
        let deadline500 = tokio::time::Instant::now() + Duration::from_secs(2);
        while capture500.count_level(Level::WARN) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline500,
                "HTTP 500 on /v1/events must keep logging WARN without suppression: hits={}, warns={:?}",
                event_hits.load(Ordering::SeqCst),
                capture500.messages_at(Level::WARN)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!reach500.is_unreachable());
        stopper500.stop();
    };
    let (follow500_res, ()) = tokio::join!(follow500_fut, driver500_fut);
    follow500_res.unwrap();
    srv_task.abort();
}

#[tokio::test]
async fn gateway_502_503_504_back_off_deduplicate_and_recover_across_flush_heartbeat_reconcile_while_500_4xx_unsuppressed()
 {
    use axum::{
        Router,
        routing::{get, put},
    };
    use reachability::test_capture::LogCapture;
    use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
    use tracing::Level;
    use tracing::instrument::WithSubscriber as _;

    // Server mode: 0 = cycle 502/503/504, 1 = 200 OK, 2 = 500/401 non-transient errors.
    let mode = Arc::new(AtomicU8::new(0));
    let gateway_seq = Arc::new(AtomicUsize::new(0));
    let wakes_hits = Arc::new(AtomicUsize::new(0));
    let hb_hits = Arc::new(AtomicUsize::new(0));
    let boards_hits = Arc::new(AtomicUsize::new(0));

    let next_gateway_status = |seq: &AtomicUsize| match seq.fetch_add(1, Ordering::SeqCst) % 3 {
        0 => StatusCode::BAD_GATEWAY,
        1 => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::GATEWAY_TIMEOUT,
    };

    let m_wakes = Arc::clone(&mode);
    let g_wakes = Arc::clone(&gateway_seq);
    let c_wakes = Arc::clone(&wakes_hits);
    let m_hb = Arc::clone(&mode);
    let g_hb = Arc::clone(&gateway_seq);
    let c_hb = Arc::clone(&hb_hits);
    let m_boards = Arc::clone(&mode);
    let g_boards = Arc::clone(&gateway_seq);
    let c_boards = Arc::clone(&boards_hits);

    let app = Router::new()
        .route(
            "/v1/devices/{device}/wakes",
            get(move || {
                let m = Arc::clone(&m_wakes);
                let g = Arc::clone(&g_wakes);
                let c = Arc::clone(&c_wakes);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    match m.load(Ordering::SeqCst) {
                        0 => (next_gateway_status(&g), "proxy restarting".to_owned()),
                        1 => (StatusCode::OK, "[]".to_owned()),
                        _ => (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            serde_json::json!({"code": "internal", "message": "wakes db error"})
                                .to_string(),
                        ),
                    }
                }
            }),
        )
        .route(
            "/v1/devices/{device}/heartbeat",
            put(move || {
                let m = Arc::clone(&m_hb);
                let g = Arc::clone(&g_hb);
                let c = Arc::clone(&c_hb);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    match m.load(Ordering::SeqCst) {
                        0 => (next_gateway_status(&g), "proxy restarting".to_owned()),
                        1 => (
                            StatusCode::OK,
                            serde_json::json!({
                                "name": "test-mac",
                                "online": true,
                                "status": "online",
                                "last_seen": "2026-12-24T00:00:00Z",
                                "role": "worker"
                            })
                            .to_string(),
                        ),
                        _ => (
                            StatusCode::UNAUTHORIZED,
                            serde_json::json!({"code": "unauthorized", "message": "bad token"})
                                .to_string(),
                        ),
                    }
                }
            }),
        )
        .route(
            "/v1/boards",
            get(move || {
                let m = Arc::clone(&m_boards);
                let g = Arc::clone(&g_boards);
                let c = Arc::clone(&c_boards);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    match m.load(Ordering::SeqCst) {
                        0 => (next_gateway_status(&g), "proxy restarting".to_owned()),
                        1 => (StatusCode::OK, "[]".to_owned()),
                        _ => (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            serde_json::json!({"code": "internal", "message": "boards failed"})
                                .to_string(),
                        ),
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let srv_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let cfg = Config {
        server: Some(url.clone()),
        device: Some("test-mac".parse().unwrap()),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };

    let t0: Timestamp = "2026-12-24T00:00:00Z".parse().unwrap();
    let fake_now = Arc::new(std::sync::Mutex::new(t0));
    let clock_ref = Arc::clone(&fake_now);
    let clock: Clock = Arc::new(move || *clock_ref.lock().unwrap());

    let client = Client::new(&url, "tok".into(), None, Some(Duration::from_secs(2))).unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };
    let reach = Arc::new(ServerReachability::new().with_clock(Arc::clone(&clock)));
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None))
        .with_clock(Arc::clone(&clock))
        .with_reachability(Arc::clone(&reach));
    daemon.runners = RunnerRegistry::new();

    // 1. 35 minutes of 502/503/504 gateway errors across StickyWakes, Heartbeat, Reconcile:
    //    shared exponential backoff cuts request volume and emits 1 initial + 2 summary WARNs.
    let (capture, subscriber) = LogCapture::new();
    async {
        for sec in (0..=2_100i64).step_by(3) {
            let now = t0 + TimeDelta::seconds(sec);
            *fake_now.lock().unwrap() = now;
            daemon.flush(now).await;
            if sec % 30 == 0 {
                daemon.heartbeat_logged(now).await;
            }
            if sec % 60 == 0 {
                daemon.reconcile_logged().await;
            }
        }
    }
    .with_subscriber(subscriber)
    .await;

    let warns = capture.messages_at(Level::WARN);
    assert_eq!(
        warns.len(),
        3,
        "35m 502/503/504 burst across 3 loops must emit 1 initial + 2 summary WARNs, got {}: {warns:?}",
        warns.len()
    );
    assert!(reach.is_unreachable());
    let total_gateway_hits = wakes_hits.load(Ordering::SeqCst)
        + hb_hits.load(Ordering::SeqCst)
        + boards_hits.load(Ordering::SeqCst);
    assert!(
        total_gateway_hits < 60,
        "backoff must cap 502/503/504 request storm across 805 ticks, got {total_gateway_hits}"
    );

    // 2. Server recovers (200 OK): 1 recovery INFO and immediate normal cadence on all 3 loops.
    mode.store(1, Ordering::SeqCst);
    wakes_hits.store(0, Ordering::SeqCst);
    hb_hits.store(0, Ordering::SeqCst);
    boards_hits.store(0, Ordering::SeqCst);
    let t_recover = t0 + TimeDelta::seconds(2_400);
    *fake_now.lock().unwrap() = t_recover;

    let (rec_capture, rec_subscriber) = LogCapture::new();
    async {
        daemon.reconcile_logged().await;
        daemon.flush(t_recover).await;
        daemon.heartbeat_logged(t_recover).await;
    }
    .with_subscriber(rec_subscriber)
    .await;

    assert!(!reach.is_unreachable());
    let rec_infos = rec_capture.messages_at(Level::INFO);
    assert_eq!(
        rec_infos.len(),
        1,
        "expected 1 recovery INFO: {rec_infos:?}"
    );
    assert_eq!(boards_hits.load(Ordering::SeqCst), 1);
    assert_eq!(wakes_hits.load(Ordering::SeqCst), 1);
    assert_eq!(hb_hits.load(Ordering::SeqCst), 1);

    // 3. HTTP 500 / 401 errors bypass suppression and backoff completely.
    mode.store(2, Ordering::SeqCst);
    let (err_capture, err_subscriber) = LogCapture::new();
    async {
        for i in 1..=3i64 {
            let now = t_recover + TimeDelta::seconds(10 + i * 3);
            *fake_now.lock().unwrap() = now;
            daemon.flush(now).await;
            daemon.heartbeat_logged(now).await;
            daemon.reconcile_logged().await;
        }
    }
    .with_subscriber(err_subscriber)
    .await;

    assert!(!reach.is_unreachable());
    let err_warns = err_capture.messages_at(Level::WARN);
    assert_eq!(
        err_warns.len(),
        9,
        "HTTP 500/401 must emit all 9 WARNs unsuppressed: {err_warns:?}"
    );

    srv_task.abort();
}

#[tokio::test]
async fn follow_event_stream_deduplicates_502_503_504_and_wakes_on_recovery() {
    use axum::Router;
    use reachability::{ReachabilityPolicy, test_capture::LogCapture};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing::Level;
    use tracing::instrument::WithSubscriber as _;

    let seq = Arc::new(AtomicUsize::new(0));
    let seq_srv = Arc::clone(&seq);
    // Simulate a reverse proxy (Caddy) answering 502/503/504 across all endpoints during a
    // board-server restart.
    let app = Router::new().fallback(move || {
        let s = Arc::clone(&seq_srv);
        async move {
            let status = match s.fetch_add(1, Ordering::SeqCst) % 3 {
                0 => StatusCode::BAD_GATEWAY,
                1 => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::GATEWAY_TIMEOUT,
            };
            (status, "upstream restarting")
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let srv_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let cfg = Config {
        server: Some(url.clone()),
        device: Some("test-mac".parse().unwrap()),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    let policy = ReachabilityPolicy {
        summary_every: Duration::from_secs(600),
        max_backoff: Duration::from_secs(10),
        event_stream_max_backoff: Duration::from_secs(10),
    };
    let reach = Arc::new(ServerReachability::with_policy(policy));
    let client = Client::new(&url, "tok".into(), None, Some(Duration::from_secs(2))).unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None)).with_reachability(Arc::clone(&reach));
    daemon.runners = RunnerRegistry::new();
    daemon.timing = Timing {
        reconcile_every: Duration::from_secs(60),
        local_interactive_sync_every: Duration::from_secs(60),
        flush_every: Duration::from_secs(60),
        heartbeat_every: Duration::from_secs(60),
        reconnect_first: Duration::from_millis(15),
        stop_budget: Duration::from_millis(200),
        ..Timing::default()
    };

    let (capture, subscriber) = LogCapture::new();
    let (stopper, mut shutdown) = Shutdown::manual();
    let follow_fut = async { daemon.follow(&mut shutdown).await }.with_subscriber(subscriber);
    let driver_fut = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while capture.count_level(Level::DEBUG) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for suppressed follow 502/503/504 events: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            capture.count_level(Level::WARN),
            1,
            "follow 502/503/504 burst must emit only 1 initial WARN: {:?}",
            capture.messages_at(Level::WARN)
        );
        assert!(reach.is_unreachable());

        // Recovery signaled by another loop wakes follow promptly.
        assert!(reach.record_reachable(ReachabilityLoop::Heartbeat, reach.now()));
        let wake_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while capture.count_level(Level::WARN) < 2 {
            assert!(
                tokio::time::Instant::now() < wake_deadline,
                "follow did not wake promptly after recovery from 502/503/504: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stopper.stop();
    };
    let (follow_res, ()) = tokio::join!(follow_fut, driver_fut);
    follow_res.unwrap();
    srv_task.abort();
}

#[tokio::test]
async fn worker_redispatch_resumes_orphaned_branch_and_unnoted_draft_pr_while_clean_task_unchanged()
{
    use crate::gh::{
        Checks, Gh, MergeState, MergeSubmit, PrState, PullRequest, ReviewDecision, Updated,
    };

    struct BranchLookupGh {
        by_branch: BTreeMap<String, PullRequest>,
    }
    impl Gh for BranchLookupGh {
        fn view<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
        ) -> BoxFuture<'a, Result<PullRequest>> {
            Box::pin(async { anyhow::bail!("unexpected view") })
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
        fn find_open_pr_for_branch<'a>(
            &'a self,
            _project: &'a Path,
            head_branch: &'a str,
        ) -> BoxFuture<'a, Result<Option<PullRequest>>> {
            let pr = self.by_branch.get(head_branch).cloned();
            Box::pin(async move { Ok(pr) })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let bare = dir.path().join("origin.git");
    let repo = dir.path().join("repo");
    std::fs::create_dir_all(&bare).unwrap();
    std::fs::create_dir_all(&repo).unwrap();

    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .output()
            .expect("run git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    run_git(&bare, &["init", "--bare", "--initial-branch=main"]);
    run_git(&repo, &["init", "--initial-branch=main"]);
    run_git(&repo, &["config", "user.email", "test@example.com"]);
    run_git(&repo, &["config", "user.name", "Test"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    run_git(&repo, &["add", "README.md"]);
    run_git(&repo, &["commit", "-m", "init"]);
    run_git(&repo, &["remote", "add", "origin", bare.to_str().unwrap()]);
    run_git(&repo, &["push", "-u", "origin", "main"]);
    run_git(&repo, &["remote", "set-head", "origin", "main"]);

    // Simulate an orphaned worker that pushed a commit on task/agent-board-777 and opened
    // a draft PR without writing a PR note on the board before dying.
    run_git(&repo, &["checkout", "-b", "task/agent-board-777"]);
    std::fs::create_dir_all(repo.join("crates/board/src")).unwrap();
    std::fs::write(
        repo.join("crates/board/src/resume_demo.rs"),
        "pub fn resumed() -> bool { true }\n",
    )
    .unwrap();
    run_git(&repo, &["add", "crates/board/src/resume_demo.rs"]);
    run_git(
        &repo,
        &["commit", "-m", "feat: partial orphaned worker progress"],
    );
    let prior_sha = run_git(&repo, &["rev-parse", "HEAD"]);
    run_git(&repo, &["push", "origin", "task/agent-board-777"]);
    run_git(&repo, &["checkout", "main"]);
    run_git(&repo, &["branch", "-D", "task/agent-board-777"]);
    run_git(
        &repo,
        &[
            "update-ref",
            "-d",
            "refs/remotes/origin/task/agent-board-777",
        ],
    );

    let srv = UsageStubServer::start().await;
    let now: Timestamp = "2026-12-26T04:20:00Z".parse().unwrap();
    let board_slug: BoardSlug = "agent-board".parse().unwrap();
    let orphaned_tid: TaskId = "agent-board-777".parse().unwrap();
    let clean_tid: TaskId = "agent-board-778".parse().unwrap();

    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!([{
                "id": "run-orphaned-777",
                "task_id": orphaned_tid,
                "board": board_slug,
                "kind": "worker",
                "origin": "managed",
                "device": "laptop-pro",
                "runner": "acp",
                "state": "orphaned",
                "worktree_branch": "task/agent-board-777",
                "cost_units": 2,
                "created_at": (now - TimeDelta::minutes(20)).to_rfc3339(),
                "updated_at": (now - TimeDelta::minutes(5)).to_rfc3339(),
                "ended_at": (now - TimeDelta::minutes(5)).to_rfc3339(),
            }]),
        ),
    );

    let draft_pr = PullRequest {
        url: "https://github.com/syz51/agent-board/pull/777".to_owned(),
        state: PrState::Open,
        draft: true,
        base_ref: "main".to_owned(),
        head_ref: "task/agent-board-777".to_owned(),
        head_oid: prior_sha.clone(),
        cross_repository: false,
        merge_commit: None,
        merge_state: MergeState::Waits,
        draft_mergeable: true,
        review_decision: ReviewDecision::None,
        checks: Checks::Pending,
        passed_checks: Vec::new(),
        billing_refused_checks: Vec::new(),
    };
    let gh = BranchLookupGh {
        by_branch: BTreeMap::from([("task/agent-board-777".to_owned(), draft_pr)]),
    };
    let daemon = srv
        .make_daemon(&home, Config::default(), UsageSource::Server)
        .with_gh(gh);

    let board = Board {
        slug: board_slug.clone(),
        title: "Agent Board".to_owned(),
        goal: String::new(),
        status: BoardStatus::Active,
        autopilot: true,
        temporary: false,
        repos: vec!["github.com/syz51/agent-board".to_owned()],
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
    let make_detail = |id: &TaskId, title: &str, with_orphan_event: bool| {
        let task: Task = serde_json::from_value(serde_json::json!({
            "id": id,
            "board": board_slug,
            "title": title,
            "body": "Body text",
            "acceptance": "Tests pass",
            "status": "open",
            "priority": "p2",
            "size": "s",
            "auto": true,
            "proposal": false,
            "created_by": "t3:user",
            "owner_stale": false,
            "blockers": [],
            "blockers_closed": true,
            "ready": true,
            "version": 1,
            "created_at": now.to_rfc3339(),
            "updated_at": now.to_rfc3339(),
        }))
        .unwrap();
        let history = if with_orphan_event {
            vec![Event {
                seq: 10,
                at: now - TimeDelta::minutes(5),
                board: Some(board_slug.clone()),
                task: Some(id.clone()),
                actor: "laptop-pro".to_owned(),
                event_type: EventType::RunOrphaned,
                payload: serde_json::json!({"run_id": "run-orphaned-777"}),
            }]
        } else {
            Vec::new()
        };
        board_proto::TaskDetail {
            task,
            children: Vec::new(),
            child_tasks: Vec::new(),
            blocks: Vec::new(),
            notes: Vec::new(),
            asks: Vec::new(),
            evidence: Vec::new(),
            history,
            handles: BTreeMap::new(),
        }
    };

    // 1. Re-dispatched task after orphaned worker: worktree bases on origin/task/agent-board-777
    //    and pre-packed context receives branch, HEAD SHA, diff-stat, draft PR URL, and prior run.
    let orphaned_detail = make_detail(&orphaned_tid, "Resumed task", true);
    let current_run_id: RunId = "run-fresh-777".parse().unwrap();
    let prepared = daemon
        .prepare_worker_worktree(
            &board,
            Some(&orphaned_detail),
            &orphaned_tid,
            Some(&current_run_id),
            &repo,
            None,
            now,
        )
        .await
        .unwrap()
        .expect("resumed worktree");
    assert_eq!(prepared.worktree.base, "origin/task/agent-board-777");
    let pw = prepared
        .prior_work
        .as_ref()
        .expect("expected PriorWorkerWork for orphaned branch + draft PR");
    assert_eq!(pw.branch, "task/agent-board-777");
    assert!(pw.worktree_based_on_prior);
    assert_eq!(pw.head_sha.as_deref(), Some(prior_sha.as_str()));
    assert_eq!(pw.ahead_commits, Some(1));
    assert!(
        pw.diff_stat
            .as_deref()
            .is_some_and(|s| s.contains("resume_demo.rs")),
        "{pw:?}"
    );
    assert_eq!(
        pw.pr_url.as_deref(),
        Some("https://github.com/syz51/agent-board/pull/777")
    );
    assert!(pw.pr_draft);
    assert!(
        pw.prior_run_summary
            .as_deref()
            .is_some_and(|s| s.contains("run-orphaned-777") && s.contains("orphaned")),
        "{pw:?}"
    );

    let mut resumed_brief = crate::brief::worker_brief_for_task_with_base(
        &board.slug,
        &orphaned_detail.task,
        crate::brief::WORKER_CLOSER,
        false,
        None,
    );
    let clean_prefix = resumed_brief.clone();
    crate::brief::append_worker_resume_assignment(
        &mut resumed_brief,
        Some(&pw.branch),
        pw.pr_url.as_deref(),
        pw.worktree_based_on_prior,
    );
    let resumed_prepack = prepack::format_worker_context_with_prior(
        &orphaned_detail,
        Some(&prepared.worktree.branch),
        Some("github.com/syz51/agent-board"),
        Some(pw),
    );
    let resumed_full = crate::brief::append_prepacked_context(resumed_brief, &resumed_prepack);
    assert!(resumed_full.starts_with(&clean_prefix));
    for needle in [
        "Resume prior work:",
        "#### Prior work to resume",
        "task/agent-board-777",
        prior_sha.as_str(),
        "resume_demo.rs",
        "https://github.com/syz51/agent-board/pull/777",
    ] {
        assert!(
            resumed_full.contains(needle),
            "missing {needle:?} in resumed worker brief"
        );
    }

    // 2. Clean task with no prior branch/PR: defaults to origin/main, prior_work is None,
    //    and brief/prepack stay identical to the clean baseline.
    let clean_detail = make_detail(&clean_tid, "Clean task", false);
    let clean_prepared = daemon
        .prepare_worker_worktree(
            &board,
            Some(&clean_detail),
            &clean_tid,
            None,
            &repo,
            None,
            now,
        )
        .await
        .unwrap()
        .expect("clean worktree");
    assert_eq!(clean_prepared.worktree.base, "origin/main");
    assert!(clean_prepared.prior_work.is_none());
    let clean_prepack = prepack::format_worker_context_with_prior(
        &clean_detail,
        Some(&clean_prepared.worktree.branch),
        Some("github.com/syz51/agent-board"),
        clean_prepared.prior_work.as_ref(),
    );
    assert_eq!(
        clean_prepack,
        prepack::format_worker_context(
            &clean_detail,
            Some(&clean_prepared.worktree.branch),
            Some("github.com/syz51/agent-board"),
        )
    );
    assert!(!clean_prepack.contains("Prior work to resume"));
}

#[tokio::test]
async fn headless_daemon_without_interactive_host_runs_pure_acp_with_zero_t3() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;
    let now: Timestamp = "2026-12-25T12:00:00Z".parse().unwrap();

    // Return empty boards and empty agents for every probe.
    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("GET".to_owned(), "/v1/boards".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        resps.insert(
            ("GET".to_owned(), "/v1/agents".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        resps.insert(
            ("GET".to_owned(), "/v1/runs".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        resps.insert(
            (
                "PUT".to_owned(),
                "/v1/devices/test-mac/heartbeat".to_owned(),
            ),
            (
                StatusCode::OK,
                serde_json::json!({"name": "test-mac", "status": "online"}),
            ),
        );
        resps.insert(
            ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
            (StatusCode::OK, serde_json::json!({"claimed": []})),
        );
    }

    let cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some("test-mac".parse().unwrap()),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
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

    let fake_acp = crate::runner::FakeRunner::new("acp");
    let mut daemon = Daemon::new_headless(ctx)
        .with_runner(fake_acp)
        .with_clock(Arc::new(move || now));
    assert!(daemon.interactive_host().is_none());

    // Local interactive sync must be a pure no-op (zero network calls) when host is None.
    assert_eq!(
        daemon.reconcile_local_interactive_running_agents(now).await,
        0
    );
    assert_eq!(daemon.reconcile_local_interactive_agents(now).await, 0);
    assert!(
        srv.bodies.lock().unwrap().is_empty(),
        "headless local interactive sync must issue zero requests"
    );

    // Full pull reconcile + heartbeat + flush succeed with zero T3 installation/config.
    daemon.reconcile(now).await.unwrap();
    assert!(daemon.send_heartbeat(now).await.unwrap());
    daemon.flush(now).await;

    let hb = daemon.build_heartbeat_at(now);
    assert_eq!(hb.runners, vec!["acp", "deterministic"]);
    assert!(hb.t3_list_holds.is_none());
}

#[tokio::test]
async fn custom_interactive_host_plugin_drives_reconcile_pause_and_wakes() {
    use crate::interactive_host::{InteractiveHost, RecentMessages, SessionInfo, UserMessage};
    use futures_util::future::BoxFuture;
    use std::sync::Mutex;

    #[derive(Default)]
    struct MockHerderHost {
        sessions: Mutex<BTreeMap<String, SessionInfo>>,
        scheduled: Mutex<BTreeSet<String>>,
        interrupted: Mutex<Vec<String>>,
        sent: Mutex<Vec<(String, String, SendMode)>>,
        recent: Mutex<BTreeMap<String, RecentMessages>>,
        tokens: Mutex<BTreeMap<String, RunTokenUsage>>,
    }

    impl InteractiveHost for MockHerderHost {
        fn kind(&self) -> &'static str {
            "herder"
        }
        fn agent_source(&self) -> AgentSource {
            AgentSource::Herder
        }
        fn native_id_key(&self) -> &'static str {
            "herder_session"
        }
        fn capabilities(&self) -> crate::interactive_host::HostCapabilities {
            crate::interactive_host::HostCapabilities {
                supports_steer: true,
                supports_interrupt: true,
                ..Default::default()
            }
        }
        fn session_info<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            let found = self.sessions.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
        }
        fn send<'a>(
            &'a self,
            sid: &'a str,
            msg: &'a str,
            mode: SendMode,
        ) -> BoxFuture<'a, Result<()>> {
            self.sent
                .lock()
                .unwrap()
                .push((sid.to_owned(), msg.to_owned(), mode));
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<()>> {
            self.interrupted.lock().unwrap().push(sid.to_owned());
            if let Some(info) = self.sessions.lock().unwrap().get_mut(sid) {
                info.busy = false;
            }
            Box::pin(async { Ok(()) })
        }
        fn recent_messages<'a>(
            &'a self,
            sid: &'a str,
        ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
            let found = self.recent.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
        }
        fn is_scheduled_session(&self, sid: &str) -> bool {
            self.scheduled.lock().unwrap().contains(sid)
        }
        fn read_session_token_usage<'a>(
            &'a self,
            sid: &'a str,
            _: Option<Timestamp>,
            _: Option<Timestamp>,
        ) -> BoxFuture<'a, Option<RunTokenUsage>> {
            let found = self.tokens.lock().unwrap().get(sid).copied();
            Box::pin(async move { found })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;
    let t0: Timestamp = "2026-12-25T12:00:00Z".parse().unwrap();
    let t1: Timestamp = "2026-12-25T12:01:00Z".parse().unwrap();

    let host = Arc::new(MockHerderHost::default());
    host.sessions.lock().unwrap().insert(
        "sess-done".into(),
        SessionInfo {
            archived: true,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(2),
            busy: false,
        },
    );
    host.sessions.lock().unwrap().insert(
        "sess-busy".into(),
        SessionInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(1),
            busy: true,
        },
    );
    host.sessions.lock().unwrap().insert(
        "sess-sched".into(),
        SessionInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(1),
            busy: true,
        },
    );
    host.scheduled.lock().unwrap().insert("sess-sched".into());
    host.tokens.lock().unwrap().insert(
        "sess-done".into(),
        RunTokenUsage {
            tokens_in: 12_000,
            cached_tokens: 8_000,
            tokens_out: 300,
            reasoning_tokens: 50,
        },
    );
    host.recent.lock().unwrap().insert(
        "sess-busy".into(),
        RecentMessages {
            busy: false,
            user: vec![UserMessage {
                text: "hello\n(wake-up 0123456789abcdef)".into(),
                run: Some("r1".into()),
            }],
        },
    );

    let agent_done: AgentId = "herder:sess-done".parse().unwrap();
    let agent_busy: AgentId = "herder:sess-busy".parse().unwrap();
    let agent_sched: AgentId = "herder:sess-sched".parse().unwrap();
    let board_slug: BoardSlug = "factory".parse().unwrap();
    let make_agent = |id: &AgentId, sid: &str| Agent {
        id: id.clone(),
        handle: id.as_str().to_owned(),
        runtime: Runtime::Antigravity,
        device: "test-mac".parse().unwrap(),
        role: AgentRole::Worker,
        title: None,
        repo: None,
        branch: None,
        cwd: None,
        native_ids: BTreeMap::from([("herder_session".into(), sid.into())]),
        forked_from: None,
        parent_agent: None,
        wakeable: Some(true),
        state: AgentState::Running,
        paused_until: None,
        boards: vec![board_slug.clone()],
        last_seen: t0,
        created_at: t0,
    };
    let a_done = make_agent(&agent_done, "sess-done");
    let a_busy = make_agent(&agent_busy, "sess-busy");
    let a_sched = make_agent(&agent_sched, "sess-sched");
    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("GET".to_owned(), "/v1/agents".to_owned()),
            (
                StatusCode::OK,
                serde_json::to_value(vec![a_done.clone(), a_busy.clone(), a_sched.clone()])
                    .unwrap(),
            ),
        );
        let mut a_done_ended = a_done.clone();
        a_done_ended.state = AgentState::Ended;
        let done_path = format!(
            "/v1/agents/{}/state",
            agent_done.as_str().replace(':', "%3A")
        );
        resps.insert(
            ("POST".to_owned(), done_path.clone()),
            (StatusCode::OK, serde_json::to_value(&a_done_ended).unwrap()),
        );
        let mut a_busy_idle = a_busy.clone();
        a_busy_idle.state = AgentState::Idle;
        resps.insert(
            (
                "POST".to_owned(),
                format!(
                    "/v1/agents/{}/state",
                    agent_busy.as_str().replace(':', "%3A")
                ),
            ),
            (StatusCode::OK, serde_json::to_value(&a_busy_idle).unwrap()),
        );
        resps.insert(
            ("GET".to_owned(), "/v1/tasks".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!([
                    {
                        "id": "factory-1",
                        "board": "factory",
                        "title": "Busy work",
                        "body": "b",
                        "acceptance": "a",
                        "status": "doing",
                        "priority": "p2",
                        "owner": agent_busy,
                        "owner_stale": false,
                        "created_by": agent_busy,
                        "auto": false,
                        "ready": false,
                        "version": 1,
                        "blockers": [],
                        "created_at": t0,
                        "updated_at": t0
                    },
                    {
                        "id": "factory-2",
                        "board": "factory",
                        "title": "Scheduled work",
                        "body": "b",
                        "acceptance": "a",
                        "status": "doing",
                        "priority": "p2",
                        "owner": agent_sched,
                        "owner_stale": false,
                        "created_by": agent_sched,
                        "auto": false,
                        "ready": false,
                        "version": 1,
                        "blockers": [],
                        "created_at": t0,
                        "updated_at": t0
                    }
                ]),
            ),
        );
    }

    let cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some("test-mac".parse().unwrap()),
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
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

    let mut daemon = Daemon::new_headless(ctx)
        .with_runner(crate::runner::FakeRunner::new("acp"))
        .with_interactive_host(Some(Arc::clone(&host) as Arc<dyn InteractiveHost>))
        .with_clock(Arc::new(move || t1));

    // 1. Local interactive reconciliation transitions archived `herder:sess-done` -> Ended
    //    and attaches token usage from `InteractiveHost::read_session_token_usage`.
    let synced = daemon.reconcile_local_interactive_running_agents(t1).await;
    assert_eq!(synced, 1);
    let done_path = format!(
        "/v1/agents/{}/state",
        agent_done.as_str().replace(':', "%3A")
    );
    let state_patch = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .find(|(m, p, _)| m == "POST" && p == &done_path)
        .map(|(_, _, b)| b.clone())
        .expect("state update for herder:sess-done");
    assert_eq!(state_patch["state"], "ended");
    assert_eq!(state_patch["token_usage"]["tokens_in"], 12_000);

    // 2. Pause-spell interrupt interrupts `herder:sess-busy` and skips scheduled `herder:sess-sched`.
    daemon
        .interrupt_for_paused_board(&board_slug, Some(t1), true, t1)
        .await;
    assert_eq!(
        host.interrupted.lock().unwrap().as_slice(),
        &["sess-busy".to_owned()]
    );

    // 3. `send_wake` and `read_messages` route `herder:` agents through `InteractiveHost`.
    let sent = daemon
        .send_wake(&agent_busy, "resume now", SendMode::Auto)
        .await;
    assert!(matches!(sent, wakes::Sent::Delivered));
    assert_eq!(
        host.sent.lock().unwrap().as_slice(),
        &[(
            "sess-busy".to_owned(),
            "resume now".to_owned(),
            SendMode::Auto
        )]
    );
    let recent = daemon.read_messages(&agent_busy).await.unwrap().unwrap();
    assert_eq!(recent.user.len(), 1);
    assert!(recent.user[0].text.contains("0123456789abcdef"));
}

#[tokio::test]
async fn headless_daemon_without_runner_does_not_claim_t3_agents_or_release_t3_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;
    let now: Timestamp = "2026-12-25T14:00:00Z".parse().unwrap();
    let since = now - chrono::Duration::minutes(45);
    let noticed = now - chrono::Duration::minutes(10);

    let board_slug: BoardSlug = "factory".parse().unwrap();
    let device: DeviceName = "test-mac".parse().unwrap();
    let t3_agent: AgentId = "t3:local-thread-1".parse().unwrap();
    let dispatch_agent: AgentId = format!("dispatch:{device}").parse().unwrap();

    let t3_info = Agent {
        id: t3_agent.clone(),
        handle: t3_agent.as_str().to_owned(),
        runtime: Runtime::Claude,
        device: device.clone(),
        role: AgentRole::Worker,
        title: None,
        repo: None,
        branch: None,
        cwd: None,
        native_ids: BTreeMap::new(),
        forked_from: None,
        parent_agent: None,
        wakeable: Some(true),
        state: AgentState::Ended,
        paused_until: None,
        boards: vec![board_slug.clone()],
        last_seen: since,
        created_at: since,
    };

    let task_id: TaskId = "factory-42".parse().unwrap();
    let doing_task: Task = serde_json::from_value(serde_json::json!({
        "id": task_id,
        "board": board_slug,
        "title": "Local T3 task",
        "body": "body",
        "acceptance": "accept",
        "status": "doing",
        "priority": "p2",
        "owner": t3_agent,
        "owner_stale": false,
        "created_by": t3_agent,
        "auto": false,
        "ready": false,
        "version": 1,
        "blockers": [],
        "created_at": since,
        "updated_at": noticed,
    }))
    .unwrap();
    let single_idle_notice = Event {
        seq: 10,
        at: noticed,
        board: Some(board_slug.clone()),
        task: Some(task_id.clone()),
        actor: "server".into(),
        event_type: EventType::TaskUpdated,
        payload: serde_json::json!({
            "fields": [],
            "idle_doing": since,
            "away": t3_agent,
        }),
    };
    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            (
                "GET".to_owned(),
                format!("/v1/agents/{}", t3_agent.as_str().replace(':', "%3A")),
            ),
            (StatusCode::OK, serde_json::to_value(&t3_info).unwrap()),
        );
        let task_detail = board_proto::TaskDetail {
            task: doing_task.clone(),
            notes: vec![],
            evidence: vec![],
            blocks: vec![],
            children: vec![],
            child_tasks: vec![],
            asks: vec![],
            history: vec![single_idle_notice],
            handles: BTreeMap::new(),
        };
        resps.insert(
            ("GET".to_owned(), format!("/v1/tasks/{task_id}")),
            (StatusCode::OK, serde_json::to_value(&task_detail).unwrap()),
        );
    }

    let cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Legacy,
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: device.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };

    // No `.with_runner(...)` and no `[acp_runner]` -> `UnconfiguredRunner` (`kind() == "none"`).
    let mut daemon = Daemon::new_headless(ctx).with_clock(Arc::new(move || now));
    assert_eq!(daemon.runner_kind(), "none");
    assert_eq!(daemon.runner_source(), None);
    assert_eq!(daemon.interactive_source(), None);

    // Mark this device as dispatching `factory` in legacy mode so `note_for_dispatch` runs.
    daemon.dispatch_claim_supported = Some(false);
    daemon.boards.insert(
        board_slug.clone(),
        serde_json::from_value(serde_json::json!({
            "slug": board_slug,
            "title": "Factory",
            "goal": "g",
            "status": "active",
            "repos": [],
            "autopilot": true,
            "coordinator": dispatch_agent,
            "home_devices": [device],
            "counts": board_proto::StatusCounts::default(),
            "open_asks": 0,
            "created_at": since,
            "updated_at": since,
        }))
        .unwrap(),
    );

    let answer_event = Event {
        seq: 11,
        at: now,
        board: Some(board_slug.clone()),
        task: Some(task_id.clone()),
        actor: "human:owner".into(),
        event_type: EventType::AskAnswered,
        payload: serde_json::json!({
            "id": 7,
            "agent": t3_agent,
        }),
    };

    // 1. `wakeable`, `Seen::needs_thread_check`, and `Reach::alone` must NOT match `t3:`.
    assert!(daemon.wakeable(Some(&t3_agent), &answer_event).is_none());
    let seen = wakes::Seen {
        agent: t3_info,
        since,
        idled: false,
        thread: wakes::ThreadCheck::NotAsked,
        idle_busy_until: None,
    };
    assert!(!seen.needs_thread_check(&device, daemon.owns_agent_source(seen.agent.id.source()),));
    assert!(matches!(
        daemon.reach(&seen, now),
        wakes::Reach::Never(wakes::Unreachable::NotT3)
    ));

    // 2. `on_event` for `AskAnswered` on a `t3:` asker must NOT queue a local wake, and
    //    `note_for_dispatch` MUST owe `Owed::Answer` instead of suppressing it.
    let reconcile = daemon.on_event(&answer_event, now).await.unwrap();
    assert!(reconcile);
    assert!(
        !daemon.state.wakes.contains_key(&t3_agent),
        "headless UnconfiguredRunner must not queue wakes for t3: agents"
    );
    assert!(
        daemon.state.owed.iter().any(|o| matches!(
            o,
            Owed::Answer { ask: 7, asker, .. } if asker == &t3_agent
        )),
        "headless UnconfiguredRunner must not suppress Owed::Answer for t3: askers"
    );

    // 3. `scan_away_doing` must NOT treat `UnconfiguredRunner::status()` (`runnable: false`)
    //    as `local_thread_gone = true` to prematurely release a `t3:` task after one notice.
    let owed_release = daemon
        .scan_away_doing(&board_slug, &dispatch_agent, &[doing_task], now)
        .await;
    assert!(!owed_release);
    assert!(
        srv.requests
            .lock()
            .unwrap()
            .iter()
            .any(|(m, p)| m == "GET" && p.starts_with("/v1/agents/")),
        "scan_away_doing must have fetched TaskDetail and Agent info"
    );
    assert!(
        !daemon
            .state
            .owed
            .iter()
            .any(|o| matches!(o, Owed::Release { task, .. } if task == &task_id)),
        "headless UnconfiguredRunner must not mark local t3: thread gone or owe Release"
    );
}

#[tokio::test]
async fn acp_runner_with_interactive_host_wakes_and_scans_interactive_agents() {
    use crate::interactive_host::{InteractiveHost, SessionInfo};
    use futures_util::future::BoxFuture;
    use std::sync::Mutex;

    #[derive(Default)]
    struct MockHerderHost {
        sessions: Mutex<BTreeMap<String, SessionInfo>>,
    }

    impl InteractiveHost for MockHerderHost {
        fn kind(&self) -> &'static str {
            "herder"
        }
        fn agent_source(&self) -> AgentSource {
            AgentSource::Herder
        }
        fn native_id_key(&self) -> &'static str {
            "herder_session"
        }
        fn capabilities(&self) -> crate::interactive_host::HostCapabilities {
            crate::interactive_host::HostCapabilities {
                supports_steer: true,
                supports_interrupt: true,
                ..Default::default()
            }
        }
        fn session_info<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            let found = self.sessions.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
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
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;
    let now: Timestamp = "2026-12-25T15:00:00Z".parse().unwrap();
    let since = now - chrono::Duration::minutes(45);
    let noticed = now - chrono::Duration::minutes(10);

    let board_slug: BoardSlug = "factory".parse().unwrap();
    let device: DeviceName = "test-mac".parse().unwrap();
    let dispatch_agent: AgentId = format!("dispatch:{device}").parse().unwrap();
    let herder_live: AgentId = "herder:sess-live".parse().unwrap();
    let herder_gone: AgentId = "herder:sess-gone".parse().unwrap();
    let acp_agent: AgentId = "antigravity:run-1".parse().unwrap();
    let t3_agent: AgentId = "t3:other-1".parse().unwrap();

    let host = Arc::new(MockHerderHost::default());
    host.sessions.lock().unwrap().insert(
        "sess-live".into(),
        SessionInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(1),
            busy: false,
        },
    );
    host.sessions.lock().unwrap().insert(
        "sess-gone".into(),
        SessionInfo {
            archived: true,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(1),
            busy: false,
        },
    );

    let make_agent = |id: &AgentId| Agent {
        id: id.clone(),
        handle: id.as_str().to_owned(),
        runtime: Runtime::Antigravity,
        device: device.clone(),
        role: AgentRole::Worker,
        title: None,
        repo: None,
        branch: None,
        cwd: None,
        native_ids: BTreeMap::new(),
        forked_from: None,
        parent_agent: None,
        wakeable: Some(true),
        state: AgentState::Ended,
        paused_until: None,
        boards: vec![board_slug.clone()],
        last_seen: since,
        created_at: since,
    };
    let make_task = |id: &str, owner: &AgentId| -> Task {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "board": board_slug,
            "title": format!("Task {id}"),
            "body": "b",
            "acceptance": "a",
            "status": "doing",
            "priority": "p2",
            "owner": owner,
            "owner_stale": false,
            "created_by": owner,
            "auto": false,
            "ready": false,
            "version": 1,
            "blockers": [],
            "created_at": since,
            "updated_at": noticed,
        }))
        .unwrap()
    };
    let live_task = make_task("factory-10", &herder_live);
    let gone_task = make_task("factory-11", &herder_gone);
    let make_notice = |seq: i64, task: &TaskId, owner: &AgentId| Event {
        seq,
        at: noticed,
        board: Some(board_slug.clone()),
        task: Some(task.clone()),
        actor: "server".into(),
        event_type: EventType::TaskUpdated,
        payload: serde_json::json!({
            "fields": [],
            "idle_doing": since,
            "away": owner,
        }),
    };
    {
        let mut resps = srv.responses.lock().unwrap();
        for agent in [&herder_live, &herder_gone] {
            resps.insert(
                (
                    "GET".to_owned(),
                    format!("/v1/agents/{}", agent.as_str().replace(':', "%3A")),
                ),
                (
                    StatusCode::OK,
                    serde_json::to_value(make_agent(agent)).unwrap(),
                ),
            );
        }
        let live_detail = board_proto::TaskDetail {
            task: live_task.clone(),
            notes: vec![],
            evidence: vec![],
            blocks: vec![],
            children: vec![],
            child_tasks: vec![],
            asks: vec![],
            history: vec![make_notice(20, &live_task.id, &herder_live)],
            handles: BTreeMap::new(),
        };
        let gone_detail = board_proto::TaskDetail {
            task: gone_task.clone(),
            notes: vec![],
            evidence: vec![],
            blocks: vec![],
            children: vec![],
            child_tasks: vec![],
            asks: vec![],
            history: vec![make_notice(21, &gone_task.id, &herder_gone)],
            handles: BTreeMap::new(),
        };
        resps.insert(
            ("GET".to_owned(), format!("/v1/tasks/{}", live_task.id)),
            (StatusCode::OK, serde_json::to_value(&live_detail).unwrap()),
        );
        resps.insert(
            ("GET".to_owned(), format!("/v1/tasks/{}", gone_task.id)),
            (StatusCode::OK, serde_json::to_value(&gone_detail).unwrap()),
        );
    }

    let cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Legacy,
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: device.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };

    let mut daemon = Daemon::new_headless(ctx)
        .with_runner(crate::runner::FakeRunner::new("acp"))
        .with_interactive_host(Some(Arc::clone(&host) as Arc<dyn InteractiveHost>))
        .with_clock(Arc::new(move || now));
    daemon.dispatch_claim_supported = Some(false);
    daemon.boards.insert(
        board_slug.clone(),
        serde_json::from_value(serde_json::json!({
            "slug": board_slug,
            "title": "Factory",
            "goal": "g",
            "status": "active",
            "repos": [],
            "autopilot": true,
            "coordinator": dispatch_agent,
            "home_devices": [device],
            "counts": board_proto::StatusCounts::default(),
            "open_asks": 0,
            "created_at": since,
            "updated_at": since,
        }))
        .unwrap(),
    );

    let answer_event = Event {
        seq: 30,
        at: now,
        board: Some(board_slug.clone()),
        task: Some(live_task.id.clone()),
        actor: "human:owner".into(),
        event_type: EventType::AskAnswered,
        payload: serde_json::json!({
            "id": 9,
            "agent": herder_live,
        }),
    };

    // 1. `wakeable` accepts both `acp` (`Antigravity`) and attached `InteractiveHost` (`Herder`),
    //    while rejecting unrelated `t3:` agents.
    assert_eq!(
        daemon.wakeable(Some(&herder_live), &answer_event),
        Some(&herder_live)
    );
    assert_eq!(
        daemon.wakeable(Some(&acp_agent), &answer_event),
        Some(&acp_agent)
    );
    assert!(daemon.wakeable(Some(&t3_agent), &answer_event).is_none());

    // 2. `AskAnswered` for an `interactive_source()` agent queues a wake AND skips `Owed::Answer`.
    let reconcile = daemon.on_event(&answer_event, now).await.unwrap();
    assert!(!reconcile);
    assert!(
        daemon.state.wakes.contains_key(&herder_live),
        "AskAnswered must queue wake for InteractiveHost agent on acp+InteractiveHost host"
    );
    assert!(
        daemon.state.owed.is_empty(),
        "note_for_dispatch skips Owed::Answer because wakeable queued the wake"
    );

    // 3. `scan_away_doing` checks `InteractiveHost::session_info` via `agent_thread_status`:
    //    archived `herder:sess-gone` owes Release after a single notice; live `herder:sess-live`
    //    waits for the repeat notice.
    let owed = daemon
        .scan_away_doing(
            &board_slug,
            &dispatch_agent,
            &[live_task.clone(), gone_task.clone()],
            now,
        )
        .await;
    assert!(owed);
    assert!(
        daemon
            .state
            .owed
            .iter()
            .any(|o| matches!(o, Owed::Release { task, .. } if task == &gone_task.id)),
        "archived InteractiveHost session must be detected as local_thread_gone"
    );
    assert!(
        !daemon
            .state
            .owed
            .iter()
            .any(|o| matches!(o, Owed::Release { task, .. } if task == &live_task.id)),
        "live InteractiveHost session must not be released after a single notice"
    );
}

#[tokio::test]
async fn acp_runner_sticky_wakes_route_to_non_runner_interactive_host_and_verify_timeouts() {
    use crate::interactive_host::{
        HostCapabilities, InteractiveHost, RecentMessages, SessionInfo, UserMessage,
    };
    use board_proto::StickyWake;
    use futures_util::future::BoxFuture;
    use std::sync::Mutex;

    #[derive(Default)]
    struct MockOrcaHost {
        sends: Mutex<Vec<(String, String, SendMode)>>,
        time_out_next_send: Mutex<Option<bool>>,
        recent: Mutex<BTreeMap<String, RecentMessages>>,
        cache_invalidations: Mutex<usize>,
    }

    impl InteractiveHost for MockOrcaHost {
        fn kind(&self) -> &'static str {
            "orca"
        }
        fn agent_source(&self) -> AgentSource {
            AgentSource::Orca
        }
        fn native_id_key(&self) -> &'static str {
            "orca_session_id"
        }
        fn capabilities(&self) -> HostCapabilities {
            HostCapabilities {
                supports_steer: true,
                supports_interrupt: false,
                ..Default::default()
            }
        }
        fn session_info<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            Box::pin(async { Ok(None) })
        }
        fn send<'a>(
            &'a self,
            sid: &'a str,
            msg: &'a str,
            mode: SendMode,
        ) -> BoxFuture<'a, Result<()>> {
            self.sends
                .lock()
                .unwrap()
                .push((sid.to_owned(), msg.to_owned(), mode));
            let timeout_mode = self.time_out_next_send.lock().unwrap().take();
            if let Some(delivered_anyway) = timeout_mode {
                if delivered_anyway {
                    let mut recent = self.recent.lock().unwrap();
                    let entry = recent.entry(sid.to_owned()).or_default();
                    entry.user.push(UserMessage {
                        text: msg.to_owned(),
                        run: None,
                    });
                }
                let sid_owned = sid.to_owned();
                return Box::pin(
                    async move { Err(TimedOut(format!("orca send {sid_owned}")).into()) },
                );
            }
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { anyhow::bail!("interrupt must not be called") })
        }
        fn recent_messages<'a>(
            &'a self,
            sid: &'a str,
        ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
            let found = self.recent.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
        }
        fn invalidate_running_cache(&self) {
            *self.cache_invalidations.lock().unwrap() += 1;
        }
    }

    use axum::{Router, extract::State, routing::any};

    #[derive(Clone, Default)]
    struct WakeStubState {
        pending: Arc<Mutex<Vec<StickyWake>>>,
        acked: Arc<Mutex<Vec<i64>>>,
    }

    async fn wake_stub_handler(
        State(state): State<WakeStubState>,
        req: axum::extract::Request,
    ) -> (StatusCode, axum::Json<serde_json::Value>) {
        let method = req.method().as_str().to_owned();
        let path = req.uri().path().to_owned();
        if method == "GET" && path.ends_with("/wakes") {
            let list = state.pending.lock().unwrap().clone();
            return (
                StatusCode::OK,
                axum::Json(serde_json::to_value(list).unwrap()),
            );
        }
        if method == "POST"
            && let Some(id_str) = path
                .strip_prefix("/v1/wakes/")
                .and_then(|s| s.strip_suffix("/ack"))
            && let Ok(id) = id_str.parse::<i64>()
        {
            state.acked.lock().unwrap().push(id);
            let mut pending = state.pending.lock().unwrap();
            let wake = if let Some(pos) = pending.iter().position(|w| w.id == id) {
                pending.remove(pos)
            } else {
                return (
                    StatusCode::NOT_FOUND,
                    axum::Json(serde_json::json!({ "code": "not_found", "message": "missing" })),
                );
            };
            return (
                StatusCode::OK,
                axum::Json(serde_json::to_value(wake).unwrap()),
            );
        }
        (
            StatusCode::NOT_FOUND,
            axum::Json(serde_json::json!({ "code": "not_found", "message": "missing" })),
        )
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let wake_state = WakeStubState::default();
    let app = Router::new()
        .route("/{*path}", any(wake_stub_handler))
        .with_state(wake_state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let now: Timestamp = "2026-12-26T10:00:00Z".parse().unwrap();
    let device: DeviceName = "test-mac".parse().unwrap();
    let orca_agent: AgentId = "orca:sess-1".parse().unwrap();

    let steer_wake = StickyWake {
        id: 101,
        run_id: None,
        agent_id: Some(orca_agent.clone()),
        device: device.clone(),
        kind: "steer".into(),
        payload: serde_json::json!({ "board": "factory", "message": "check edge case" }),
        created_at: now,
        delivered_at: None,
        expires_at: None,
    };
    let answered_wake = StickyWake {
        id: 102,
        run_id: None,
        agent_id: Some(orca_agent.clone()),
        device: device.clone(),
        kind: "answered".into(),
        payload: serde_json::json!({
            "board": "factory",
            "ask_id": 7,
            "task_id": "factory-42",
            "answer": "Ship it",
        }),
        created_at: now,
        delivered_at: None,
        expires_at: None,
    };
    wake_state
        .pending
        .lock()
        .unwrap()
        .extend([steer_wake, answered_wake]);

    let cfg = Config {
        server: Some(format!("http://{addr}")),
        device: Some(device.clone()),
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: device.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };

    let acp_runner = crate::runner::FakeRunner::new("acp");
    let host = Arc::new(MockOrcaHost::default());
    let mut daemon = Daemon::new_headless(ctx)
        .with_runner(acp_runner.clone())
        .with_interactive_host(Some(Arc::clone(&host) as Arc<dyn InteractiveHost>))
        .with_clock(Arc::new(move || now));

    // 1. Direct delivery of steer + answered sticky wakes routes via MockOrcaHost::send (never AcpRunner).
    let delivered = daemon.poll_sticky_wakes(now).await.unwrap();
    assert_eq!(delivered, 2);
    assert_eq!(wake_state.acked.lock().unwrap().as_slice(), &[101, 102]);
    assert!(
        acp_runner.sends().is_empty(),
        "ACP runner must not receive sticky wakes for attached InteractiveHost sessions"
    );
    {
        let sends = host.sends.lock().unwrap();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0].0, "sess-1");
        assert!(sends[0].1.contains("check edge case"), "{}", sends[0].1);
        assert!(sends[0].1.contains("(wake-up "), "{}", sends[0].1);
        assert_eq!(sends[0].2, SendMode::Auto);
        assert_eq!(sends[1].0, "sess-1");
        assert!(
            sends[1]
                .1
                .contains("the user answered ask #7 about factory-42: \"Ship it\""),
            "{}",
            sends[1].1
        );
        assert!(sends[1].1.contains("(wake-up "), "{}", sends[1].1);
        assert_eq!(sends[1].2, SendMode::Auto);
    }
    assert!(
        daemon.state.unsure_wakes.is_empty(),
        "acked sticky wakes must be cleared from unsure_wakes"
    );
    assert_eq!(*host.cache_invalidations.lock().unwrap(), 2);

    // 2. Timeout -> write-before-send persists in unsure_sends, avoids double-send before
    //    SEND_CHECK_AFTER, and acks once host.recent_messages confirms delivery.
    let timeout_wake = StickyWake {
        id: 103,
        run_id: None,
        agent_id: Some(orca_agent.clone()),
        device: device.clone(),
        kind: "steer".into(),
        payload: serde_json::json!({ "board": "factory", "message": "timeout but arrived" }),
        created_at: now,
        delivered_at: None,
        expires_at: None,
    };
    wake_state.pending.lock().unwrap().push(timeout_wake);
    *host.time_out_next_send.lock().unwrap() = Some(true);

    assert_eq!(daemon.poll_sticky_wakes(now).await.unwrap(), 0);
    assert_eq!(host.sends.lock().unwrap().len(), 3);
    assert!(acp_runner.sends().is_empty());
    assert!(
        daemon.state.unsure_wakes.contains_key(&orca_agent),
        "timed-out sticky wake must remain in unsure_wakes"
    );
    assert!(
        !wake_state.acked.lock().unwrap().contains(&103),
        "timed-out sticky wake must not be acked before verification"
    );
    let persisted = daemon.db.load_watch_state().unwrap().unsure_wakes;
    assert!(
        persisted.contains_key(&orca_agent),
        "write-before-send must persist unsure_sends in daemon.db"
    );

    // Before SEND_CHECK_AFTER: must not re-send or ack yet.
    assert_eq!(
        daemon
            .poll_sticky_wakes(now + TimeDelta::seconds(10))
            .await
            .unwrap(),
        0
    );
    assert_eq!(host.sends.lock().unwrap().len(), 3);

    // After SEND_CHECK_AFTER: verify_unsure_sticky_wakes reads host.recent_messages and acks.
    let later = now + SEND_CHECK_AFTER + TimeDelta::seconds(1);
    assert_eq!(daemon.poll_sticky_wakes(later).await.unwrap(), 1);
    assert_eq!(
        host.sends.lock().unwrap().len(),
        3,
        "confirmed timed-out wake must not be re-sent"
    );
    assert!(daemon.state.unsure_wakes.is_empty());
    assert!(
        daemon
            .db
            .load_watch_state()
            .unwrap()
            .unsure_wakes
            .is_empty()
    );
    assert!(
        wake_state.acked.lock().unwrap().contains(&103),
        "confirmed timed-out wake must be acked"
    );

    // 3. Timeout where host.recent_messages confirms the message did NOT arrive (idle, empty):
    //    resends once via MockOrcaHost::send and acks.
    let missing_wake = StickyWake {
        id: 104,
        run_id: None,
        agent_id: Some(orca_agent.clone()),
        device: device.clone(),
        kind: "steer".into(),
        payload: serde_json::json!({ "board": "factory", "message": "timeout and missing" }),
        created_at: later,
        delivered_at: None,
        expires_at: None,
    };
    wake_state.pending.lock().unwrap().push(missing_wake);
    *host.time_out_next_send.lock().unwrap() = Some(false);
    assert_eq!(daemon.poll_sticky_wakes(later).await.unwrap(), 0);
    assert_eq!(host.sends.lock().unwrap().len(), 4);
    assert!(daemon.state.unsure_wakes.contains_key(&orca_agent));

    let after_check = later + SEND_CHECK_AFTER + TimeDelta::seconds(1);
    assert_eq!(daemon.poll_sticky_wakes(after_check).await.unwrap(), 1);
    assert_eq!(
        host.sends.lock().unwrap().len(),
        5,
        "confirmed-missing timed-out wake must be resent once via InteractiveHost::send"
    );
    assert!(acp_runner.sends().is_empty());
    assert!(daemon.state.unsure_wakes.is_empty());
    assert!(
        wake_state.acked.lock().unwrap().contains(&104),
        "resent sticky wake must be acked after delivery"
    );
    server_task.abort();
}

#[tokio::test]
async fn acp_runner_sticky_cancel_wake_routes_to_interactive_host_interrupt_and_unsupported() {
    use crate::interactive_host::{HostCapabilities, InteractiveHost, RecentMessages, SessionInfo};
    use board_proto::StickyWake;
    use futures_util::future::BoxFuture;
    use std::sync::Mutex;

    struct MockCancelHost {
        supports_interrupt: bool,
        interrupts: Mutex<Vec<String>>,
    }

    impl InteractiveHost for MockCancelHost {
        fn kind(&self) -> &'static str {
            "orca"
        }
        fn agent_source(&self) -> AgentSource {
            AgentSource::Orca
        }
        fn native_id_key(&self) -> &'static str {
            "orca_session_id"
        }
        fn capabilities(&self) -> HostCapabilities {
            HostCapabilities {
                supports_steer: true,
                supports_interrupt: self.supports_interrupt,
                ..Default::default()
            }
        }
        fn session_info<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            Box::pin(async { Ok(None) })
        }
        fn send<'a>(&'a self, _: &'a str, _: &'a str, _: SendMode) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<()>> {
            self.interrupts.lock().unwrap().push(sid.to_owned());
            Box::pin(async { Ok(()) })
        }
        fn recent_messages<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
            Box::pin(async { Ok(None) })
        }
    }

    let now: Timestamp = "2026-12-26T10:30:00Z".parse().unwrap();
    let device: DeviceName = "test-mac".parse().unwrap();

    // Case 1: supports_interrupt = false (Orca-like) -> records Trail Rule sticky_cancel_unsupported,
    // does NOT invoke host.interrupt or AcpRunner::cancel, acks the wake, and keeps server Run live.
    {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let srv = UsageStubServer::start().await;
        let orca_agent: AgentId = "orca:sess-no-int".parse().unwrap();
        let run_id: board_proto::RunId = "run-orca-1".parse().unwrap();
        let cancel_wake = StickyWake {
            id: 201,
            run_id: Some(run_id.clone()),
            agent_id: Some(orca_agent.clone()),
            device: device.clone(),
            kind: "cancel".into(),
            payload: serde_json::json!({
                "board": "factory",
                "task_id": "factory-99",
                "reason": "user stopped session",
            }),
            created_at: now,
            delivered_at: None,
            expires_at: None,
        };
        {
            let mut resps = srv.responses.lock().unwrap();
            resps.insert(
                ("GET".into(), format!("/v1/devices/{device}/wakes")),
                (
                    StatusCode::OK,
                    serde_json::to_value(vec![cancel_wake.clone()]).unwrap(),
                ),
            );
            resps.insert(
                ("POST".into(), "/v1/wakes/201/ack".into()),
                (StatusCode::OK, serde_json::to_value(&cancel_wake).unwrap()),
            );
        }

        let cfg = Config {
            server: Some(format!("http://{}", srv.addr)),
            device: Some(device.clone()),
            ..Config::default()
        };
        let client = Client::new(
            cfg.server.as_deref().unwrap(),
            "test-token".to_owned(),
            None,
            None,
        )
        .unwrap();
        let ctx = Ctx {
            home: home.clone(),
            config: cfg,
            device: device.clone(),
            repo: crate::identity::RepoInfo::default(),
            known: None,
            client,
        };
        let acp_runner = crate::runner::FakeRunner::new("acp");
        let host = Arc::new(MockCancelHost {
            supports_interrupt: false,
            interrupts: Mutex::new(Vec::new()),
        });
        let mut daemon = Daemon::new_headless(ctx)
            .with_runner(acp_runner.clone())
            .with_interactive_host(Some(Arc::clone(&host) as Arc<dyn InteractiveHost>))
            .with_clock(Arc::new(move || now));

        assert_eq!(daemon.poll_sticky_wakes(now).await.unwrap(), 1);
        assert!(
            host.interrupts.lock().unwrap().is_empty(),
            "host.interrupt must not be called when supports_interrupt is false"
        );
        assert!(
            acp_runner.cancels().is_empty(),
            "ACP runner must not receive cancels for InteractiveHost sessions"
        );
        let reqs = srv.requests.lock().unwrap();
        assert!(
            reqs.iter()
                .any(|(m, p)| m == "POST" && p == "/v1/wakes/201/ack"),
            "unsupported cancel wake must be acked"
        );
        assert!(
            !reqs
                .iter()
                .any(|(m, p)| m == "PATCH" && p == &format!("/v1/runs/{run_id}")),
            "unsupported cancel must keep server Run live"
        );
        let drops_path = home.state_dir().join("daemon-drops.jsonl");
        let drops_raw = std::fs::read_to_string(&drops_path).expect("daemon-drops.jsonl exists");
        let drops: Vec<serde_json::Value> = drops_raw
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(
            drops.iter().any(|d| {
                d["kind"] == "sticky_cancel_unsupported"
                    && d["agent"] == "orca:sess-no-int"
                    && d["board"] == "factory"
                    && d["task"] == "factory-99"
            }),
            "expected sticky_cancel_unsupported Trail Rule drop, got: {drops:?}"
        );
        let cancels_path = home.state_dir().join("runner-cancels.jsonl");
        let cancels_raw =
            std::fs::read_to_string(&cancels_path).expect("runner-cancels.jsonl exists");
        let cancels: Vec<serde_json::Value> = cancels_raw
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(
            cancels.iter().any(|c| {
                c["runner"] == "orca"
                    && c["native_id"] == "sess-no-int"
                    && c["supported"] == false
                    && c["outcome"] == "unsupported"
            }),
            "expected runner-cancels.jsonl unsupported entry, got: {cancels:?}"
        );
    }

    // Case 2: supports_interrupt = true -> calls host.interrupt(native_id), records cancel
    // trail, does NOT invoke AcpRunner::cancel, and acks the wake.
    {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let srv = UsageStubServer::start().await;
        let orca_agent: AgentId = "orca:sess-can-int".parse().unwrap();
        let cancel_wake = StickyWake {
            id: 202,
            run_id: None,
            agent_id: Some(orca_agent.clone()),
            device: device.clone(),
            kind: "cancel".into(),
            payload: serde_json::json!({ "board": "factory", "reason": "preempted" }),
            created_at: now,
            delivered_at: None,
            expires_at: None,
        };
        {
            let mut resps = srv.responses.lock().unwrap();
            resps.insert(
                ("GET".into(), format!("/v1/devices/{device}/wakes")),
                (
                    StatusCode::OK,
                    serde_json::to_value(vec![cancel_wake.clone()]).unwrap(),
                ),
            );
            resps.insert(
                ("POST".into(), "/v1/wakes/202/ack".into()),
                (StatusCode::OK, serde_json::to_value(&cancel_wake).unwrap()),
            );
        }

        let cfg = Config {
            server: Some(format!("http://{}", srv.addr)),
            device: Some(device.clone()),
            ..Config::default()
        };
        let client = Client::new(
            cfg.server.as_deref().unwrap(),
            "test-token".to_owned(),
            None,
            None,
        )
        .unwrap();
        let ctx = Ctx {
            home: home.clone(),
            config: cfg,
            device: device.clone(),
            repo: crate::identity::RepoInfo::default(),
            known: None,
            client,
        };
        let acp_runner = crate::runner::FakeRunner::new("acp");
        let host = Arc::new(MockCancelHost {
            supports_interrupt: true,
            interrupts: Mutex::new(Vec::new()),
        });
        let mut daemon = Daemon::new_headless(ctx)
            .with_runner(acp_runner.clone())
            .with_interactive_host(Some(Arc::clone(&host) as Arc<dyn InteractiveHost>))
            .with_clock(Arc::new(move || now));

        assert_eq!(daemon.poll_sticky_wakes(now).await.unwrap(), 1);
        assert_eq!(
            host.interrupts.lock().unwrap().as_slice(),
            &["sess-can-int".to_owned()]
        );
        assert!(acp_runner.cancels().is_empty());
        assert!(
            srv.requests
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p)| m == "POST" && p == "/v1/wakes/202/ack"),
            "interrupted cancel wake must be acked"
        );
        assert!(
            !home.state_dir().join("daemon-drops.jsonl").exists(),
            "supported interrupt must not record a sticky_cancel_unsupported drop"
        );
        let cancels_path = home.state_dir().join("runner-cancels.jsonl");
        let cancels_raw =
            std::fs::read_to_string(&cancels_path).expect("runner-cancels.jsonl exists");
        let cancels: Vec<serde_json::Value> = cancels_raw
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(
            cancels.iter().any(|c| {
                c["runner"] == "orca"
                    && c["native_id"] == "sess-can-int"
                    && c["supported"] == true
                    && c["outcome"] == "interrupted"
            }),
            "expected runner-cancels.jsonl interrupted entry, got: {cancels:?}"
        );
    }
}

#[tokio::test]
async fn acp_runner_with_orca_host_syncs_resource_ledger_and_does_not_stall_pull_when_closed() {
    use crate::interactive_host::{InteractiveHost, RunningBatch, SessionInfo};
    use crate::local_db::{ResourceEntry, ResourceOrigin};
    use futures_util::future::BoxFuture;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct MockOrcaHost {
        available: AtomicBool,
        fail_listing: AtomicBool,
        running: Mutex<Vec<String>>,
    }

    impl MockOrcaHost {
        fn new(available: bool, running: Vec<String>) -> Self {
            Self {
                available: AtomicBool::new(available),
                fail_listing: AtomicBool::new(false),
                running: Mutex::new(running),
            }
        }
    }

    impl InteractiveHost for MockOrcaHost {
        fn kind(&self) -> &'static str {
            "orca"
        }
        fn agent_source(&self) -> AgentSource {
            AgentSource::Orca
        }
        fn native_id_key(&self) -> &'static str {
            "orca_session_id"
        }
        fn is_available(&self) -> BoxFuture<'_, bool> {
            let avail = self.available.load(Ordering::SeqCst);
            Box::pin(async move { avail })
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
        fn running_sessions<'a>(&'a self, _: &'a Path) -> BoxFuture<'a, Result<Vec<String>>> {
            let avail = self.available.load(Ordering::SeqCst);
            let fail = self.fail_listing.load(Ordering::SeqCst);
            let ids = self.running.lock().unwrap().clone();
            Box::pin(async move {
                if !avail || fail {
                    anyhow::bail!("orca CLI unreachable");
                }
                Ok(ids)
            })
        }
        fn running_sessions_batch<'a>(
            &'a self,
            _: &'a [&'a Path],
        ) -> BoxFuture<'a, Option<RunningBatch>> {
            let avail = self.available.load(Ordering::SeqCst);
            let fail = self.fail_listing.load(Ordering::SeqCst);
            let ids = self.running.lock().unwrap().clone();
            Box::pin(async move {
                if !avail || fail {
                    return None;
                }
                Some(RunningBatch {
                    sessions: ids.into_iter().collect(),
                    unread: Vec::new(),
                    holds: Vec::new(),
                })
            })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let project_dir = dir.path().join("repo");
    std::fs::create_dir_all(&project_dir).unwrap();
    let srv = UsageStubServer::start().await;
    let t0: Timestamp = "2026-12-26T09:00:00Z".parse().unwrap();
    let t1: Timestamp = "2026-12-26T09:01:00Z".parse().unwrap();
    let t2: Timestamp = "2026-12-26T09:02:00Z".parse().unwrap();
    let device: DeviceName = "test-mac".parse().unwrap();
    let dispatch_agent: AgentId = format!("dispatch:{device}").parse().unwrap();

    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("PUT".to_owned(), format!("/v1/devices/{device}/heartbeat")),
            (
                StatusCode::OK,
                serde_json::json!({ "name": device, "status": "online" }),
            ),
        );
        resps.insert(
            ("POST".to_owned(), "/v1/agents".to_owned()),
            (
                StatusCode::OK,
                serde_json::to_value(Agent {
                    id: dispatch_agent.clone(),
                    handle: dispatch_agent.as_str().to_owned(),
                    runtime: Runtime::Antigravity,
                    device: device.clone(),
                    role: AgentRole::Coordinator,
                    title: None,
                    repo: None,
                    branch: None,
                    cwd: None,
                    native_ids: BTreeMap::new(),
                    forked_from: None,
                    parent_agent: None,
                    wakeable: Some(false),
                    state: AgentState::Running,
                    paused_until: None,
                    boards: vec![],
                    last_seen: t0,
                    created_at: t0,
                })
                .unwrap(),
            ),
        );
        resps.insert(
            ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
            (StatusCode::OK, serde_json::json!({ "claimed": [] })),
        );
        resps.insert(
            ("GET".to_owned(), format!("/v1/devices/{device}/wakes")),
            (StatusCode::OK, serde_json::json!({ "wakes": [] })),
        );
    }

    let mut projects = BTreeMap::new();
    projects.insert("github.com/syz51/agent-board".to_owned(), project_dir);
    let cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(8),
        reserve_runs: Some(1), // reserve = 2 units
        projects,
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: device.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };

    let host = Arc::new(MockOrcaHost::new(true, vec!["orca-live-1".to_owned()]));
    let mut daemon = Daemon::new_headless(ctx)
        .with_runner(crate::runner::FakeRunner::new("acp"))
        .with_interactive_host(Some(Arc::clone(&host) as Arc<dyn InteractiveHost>))
        .with_clock(Arc::new(move || t0));
    daemon.dispatch_claim_supported = Some(true);

    // Seed passive hook.sock rows for other runtimes plus a stale Orca row.
    for (entry_id, agent_id) in [
        ("interactive:claude:passive-1", "claude:passive-1"),
        ("interactive:orca:stale-old", "orca:stale-old"),
    ] {
        daemon
            .db
            .upsert_resource(&ResourceEntry {
                entry_id: entry_id.to_owned(),
                origin: ResourceOrigin::Interactive,
                agent_id: Some(agent_id.to_owned()),
                run_id: None,
                cost_units: 2,
                updated_at: t0,
            })
            .unwrap();
    }

    // 1. Orca open with 1 active turn: heartbeat syncs `interactive:orca:orca-live-1`,
    //    clears `interactive:orca:stale-old`, preserves passive `interactive:claude:passive-1`,
    //    and reports `free_units` reflecting both interactive entries (8 - max(2, 4) = 4).
    assert!(daemon.send_heartbeat(t0).await.unwrap());
    let ids: Vec<String> = daemon
        .db
        .list_resources()
        .unwrap()
        .into_iter()
        .map(|r| r.entry_id)
        .collect();
    assert_eq!(
        ids,
        vec![
            "interactive:claude:passive-1",
            "interactive:orca:orca-live-1",
        ]
    );
    let hb_open = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(m, p, _)| m == "PUT" && p.ends_with("/heartbeat"))
        .map(|(_, _, b)| b.clone())
        .expect("heartbeat request");
    assert_eq!(hb_open["free_units"], 4);

    // 2. Orca closed (`is_available() == false`): `reconcile_pull` clears stale
    //    `interactive:orca:orca-live-1`, preserves passive `interactive:claude:passive-1`,
    //    does NOT set `load_unknown()`, and still requests LLM `worker` claims in pull dispatch.
    host.available.store(false, Ordering::SeqCst);
    srv.bodies.lock().unwrap().clear();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    assert!(daemon.reconcile_pull(&[], t1, deadline).await.unwrap());
    assert!(
        daemon.load_unknown().is_none(),
        "closed non-runner OrcaHost must not set load_unknown()"
    );
    assert!(
        daemon.dispatcher_warnings.device_hold.is_none(),
        "closed non-runner OrcaHost must not persist a t3_list_hold warning"
    );
    let ids_closed: Vec<String> = daemon
        .db
        .list_resources()
        .unwrap()
        .into_iter()
        .map(|r| r.entry_id)
        .collect();
    assert_eq!(ids_closed, vec!["interactive:claude:passive-1"]);
    let claim_body = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .find(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
        .map(|(_, _, b)| b.clone())
        .expect("ACP pull claim while Orca is closed");
    let kinds: Vec<&str> = claim_body["supported_kinds"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(
        kinds.contains(&"worker"),
        "closed OrcaHost must not withhold LLM pull claim kinds: {kinds:?}"
    );
    assert_eq!(claim_body["free_units"], 6);

    // 3. Even if Orca reports available then fails mid-listing, ACP pull dispatch is still
    //    not stalled by `load_unknown()` holds.
    host.available.store(true, Ordering::SeqCst);
    host.fail_listing.store(true, Ordering::SeqCst);
    srv.bodies.lock().unwrap().clear();
    assert!(daemon.reconcile_pull(&[], t2, deadline).await.unwrap());
    assert!(daemon.load_unknown().is_none());
    let claim_body_err = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .find(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
        .map(|(_, _, b)| b.clone())
        .expect("ACP pull claim when non-runner listing fails");
    let kinds_err: Vec<&str> = claim_body_err["supported_kinds"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(
        kinds_err.contains(&"worker"),
        "transient non-runner listing failure must not stall ACP pull claims: {kinds_err:?}"
    );

    // 4. Legacy `read_running` + `sync_resource_ledger` also picks up non-runner Orca sessions.
    host.fail_listing.store(false, Ordering::SeqCst);
    daemon.running = None;
    daemon.read_running().await;
    assert_eq!(daemon.other_turns(), vec!["orca-live-1"]);
    daemon.sync_resource_ledger(t2);
    let ids_legacy: Vec<String> = daemon
        .db
        .list_resources()
        .unwrap()
        .into_iter()
        .map(|r| r.entry_id)
        .collect();
    assert_eq!(
        ids_legacy,
        vec![
            "interactive:claude:passive-1",
            "interactive:orca:orca-live-1",
        ]
    );
}

#[tokio::test]
async fn dual_host_reconcile_handles_secondary_hosts_zero_overhead_and_fault_isolation() {
    use crate::interactive_host::{InteractiveHost, RecentMessages, SessionInfo};
    use futures_util::future::BoxFuture;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;

    struct CountingMockHost {
        kind: &'static str,
        source: AgentSource,
        native_key: &'static str,
        sessions: Mutex<BTreeMap<String, SessionInfo>>,
        tokens: Mutex<BTreeMap<String, RunTokenUsage>>,
        fail_session_info: AtomicBool,
        session_info_calls: AtomicUsize,
        token_calls: AtomicUsize,
    }

    impl CountingMockHost {
        fn new(kind: &'static str, source: AgentSource, native_key: &'static str) -> Self {
            Self {
                kind,
                source,
                native_key,
                sessions: Mutex::new(BTreeMap::new()),
                tokens: Mutex::new(BTreeMap::new()),
                fail_session_info: AtomicBool::new(false),
                session_info_calls: AtomicUsize::new(0),
                token_calls: AtomicUsize::new(0),
            }
        }
    }

    impl InteractiveHost for CountingMockHost {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn agent_source(&self) -> AgentSource {
            self.source
        }
        fn native_id_key(&self) -> &'static str {
            self.native_key
        }
        fn session_info<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            self.session_info_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_session_info.load(Ordering::SeqCst) {
                let kind = self.kind;
                return Box::pin(async move { anyhow::bail!("{kind} host unreachable") });
            }
            let found = self.sessions.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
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
        ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
            Box::pin(async { Ok(None) })
        }
        fn read_session_token_usage<'a>(
            &'a self,
            sid: &'a str,
            _: Option<Timestamp>,
            _: Option<Timestamp>,
        ) -> BoxFuture<'a, Option<RunTokenUsage>> {
            self.token_calls.fetch_add(1, Ordering::SeqCst);
            let found = self.tokens.lock().unwrap().get(sid).copied();
            Box::pin(async move { found })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;
    let t0: Timestamp = "2026-12-26T12:00:00Z".parse().unwrap();
    let t1: Timestamp = "2026-12-26T12:01:00Z".parse().unwrap();

    let orca = Arc::new(CountingMockHost::new(
        "orca",
        AgentSource::Orca,
        "orca_session_id",
    ));
    let t3 = Arc::new(CountingMockHost::new("t3", AgentSource::T3, "t3_thread"));

    let make_agent = |id: &str, device: &str, state: AgentState, native_key: &str| {
        let aid: AgentId = id.parse().unwrap();
        Agent {
            id: aid.clone(),
            handle: aid.as_str().to_owned(),
            runtime: Runtime::Antigravity,
            device: device.parse().unwrap(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::from([(native_key.to_owned(), aid.native().to_owned())]),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
            state,
            paused_until: None,
            boards: vec![],
            last_seen: t0,
            created_at: t0,
        }
    };

    let cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some("test-mac".parse().unwrap()),
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };

    // --- 1. Zero extra RPC calls when no active/idle local agents exist for secondary host ---
    let orca_live = make_agent(
        "orca:orca-busy-1",
        "test-mac",
        AgentState::Running,
        "orca_session_id",
    );
    let remote_t3 = make_agent(
        "t3:remote-thr-1",
        "other-mac",
        AgentState::Running,
        "t3_thread",
    );
    orca.sessions.lock().unwrap().insert(
        "orca-busy-1".into(),
        SessionInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(1),
            busy: true,
        },
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/agents".to_owned()),
        (
            StatusCode::OK,
            serde_json::to_value(vec![orca_live.clone(), remote_t3.clone()]).unwrap(),
        ),
    );

    let mut daemon = Daemon::new_headless(ctx)
        .with_runner(crate::runner::FakeRunner::new("acp"))
        .with_interactive_host(Some(Arc::clone(&orca) as Arc<dyn InteractiveHost>))
        .with_extra_interactive_hosts(vec![Arc::clone(&t3) as Arc<dyn InteractiveHost>])
        .with_clock(Arc::new(move || t1));

    assert_eq!(
        daemon.reconcile_local_interactive_running_agents(t1).await,
        0
    );
    assert_eq!(daemon.reconcile_local_interactive_agents(t1).await, 0);
    assert_eq!(
        t3.session_info_calls.load(Ordering::SeqCst),
        0,
        "secondary T3 host must receive zero session_info RPCs when no local t3: agents exist"
    );
    assert_eq!(
        t3.token_calls.load(Ordering::SeqCst),
        0,
        "secondary T3 host must receive zero token reads when no local t3: agents exist"
    );
    // Only running (1 from fast sync + 1 from full sync) and idle (1 from full sync) GET /v1/agents
    // requests should be issued; zero GET /v1/tasks probes.
    let agent_gets = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "GET" && p == "/v1/agents")
        .count();
    let task_gets = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, p, _)| m == "GET" && p == "/v1/tasks")
        .count();
    assert_eq!(agent_gets, 3);
    assert_eq!(task_gets, 0);

    // --- 2. Primary = Orca, Secondary = T3: settles local t3: running agent + attaches tokens ---
    let t3_settled = make_agent(
        "t3:mcp:settled-1",
        "test-mac",
        AgentState::Running,
        "t3_thread",
    );
    t3.sessions.lock().unwrap().insert(
        "mcp:settled-1".into(),
        SessionInfo {
            archived: false,
            settled: true,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(2),
            busy: false,
        },
    );
    t3.tokens.lock().unwrap().insert(
        "mcp:settled-1".into(),
        RunTokenUsage {
            tokens_in: 4_200,
            cached_tokens: 1_000,
            tokens_out: 150,
            reasoning_tokens: 20,
        },
    );
    let t3_settled_path = format!(
        "/v1/agents/{}/state",
        t3_settled.id.as_str().replace(':', "%3A")
    );
    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("GET".to_owned(), "/v1/agents".to_owned()),
            (
                StatusCode::OK,
                serde_json::to_value(vec![orca_live.clone(), t3_settled.clone()]).unwrap(),
            ),
        );
        let mut t3_ended = t3_settled.clone();
        t3_ended.state = AgentState::Ended;
        resps.insert(
            ("POST".to_owned(), t3_settled_path.clone()),
            (StatusCode::OK, serde_json::to_value(&t3_ended).unwrap()),
        );
    }
    srv.bodies.lock().unwrap().clear();

    assert_eq!(
        daemon.reconcile_local_interactive_running_agents(t1).await,
        1
    );
    let patch = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .find(|(m, p, _)| m == "POST" && p == &t3_settled_path)
        .map(|(_, _, b)| b.clone())
        .expect("state update for secondary t3: agent");
    assert_eq!(patch["state"], "ended");
    assert_eq!(patch["token_usage"]["tokens_in"], 4_200);

    // --- 3. Fault isolation: unreachable primary Orca must NOT block secondary T3 sync ---
    orca.fail_session_info.store(true, Ordering::SeqCst);
    srv.bodies.lock().unwrap().clear();
    assert_eq!(
        daemon.reconcile_local_interactive_running_agents(t1).await,
        1,
        "secondary T3 agent must still reconcile when primary Orca host returns an error"
    );

    // --- 4. Reverse direction: Primary = T3 (failing), Secondary = Orca (healthy) ---
    orca.fail_session_info.store(false, Ordering::SeqCst);
    t3.fail_session_info.store(true, Ordering::SeqCst);
    let orca_closed = make_agent(
        "orca:orca-closed-2",
        "test-mac",
        AgentState::Running,
        "orca_session_id",
    );
    orca.sessions.lock().unwrap().insert(
        "orca-closed-2".into(),
        SessionInfo {
            archived: true,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(1),
            busy: false,
        },
    );
    let orca_closed_path = format!(
        "/v1/agents/{}/state",
        orca_closed.id.as_str().replace(':', "%3A")
    );
    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("GET".to_owned(), "/v1/agents".to_owned()),
            (
                StatusCode::OK,
                serde_json::to_value(vec![t3_settled.clone(), orca_closed.clone()]).unwrap(),
            ),
        );
        let mut orca_ended = orca_closed.clone();
        orca_ended.state = AgentState::Ended;
        resps.insert(
            ("POST".to_owned(), orca_closed_path.clone()),
            (StatusCode::OK, serde_json::to_value(&orca_ended).unwrap()),
        );
    }
    srv.bodies.lock().unwrap().clear();

    daemon = daemon
        .with_interactive_host(Some(Arc::clone(&t3) as Arc<dyn InteractiveHost>))
        .with_extra_interactive_hosts(vec![Arc::clone(&orca) as Arc<dyn InteractiveHost>]);

    assert_eq!(
        daemon.reconcile_local_interactive_running_agents(t1).await,
        1,
        "secondary Orca agent must still reconcile when primary T3 host returns an error"
    );
    let orca_patch = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .find(|(m, p, _)| m == "POST" && p == &orca_closed_path)
        .map(|(_, _, b)| b.clone())
        .expect("state update for secondary orca: agent");
    assert_eq!(orca_patch["state"], "ended");
}

#[tokio::test]
async fn dual_host_wakes_sticky_wakes_cancels_and_probes_route_to_matching_host() {
    use crate::interactive_host::{
        HostCapabilities, InteractiveHost, NoopHost, RecentMessages, SessionInfo, UserMessage,
    };
    use board_proto::StickyWake;
    use futures_util::future::BoxFuture;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;

    struct MockDualHost {
        kind: &'static str,
        source: AgentSource,
        native_key: &'static str,
        supports_interrupt: bool,
        sessions: Mutex<BTreeMap<String, SessionInfo>>,
        recent: Mutex<BTreeMap<String, RecentMessages>>,
        sends: Mutex<Vec<(String, String, SendMode)>>,
        interrupts: Mutex<Vec<String>>,
        session_info_calls: Mutex<Vec<String>>,
        recent_message_calls: Mutex<Vec<String>>,
        cache_invalidations: AtomicUsize,
    }

    impl MockDualHost {
        fn new(
            kind: &'static str,
            source: AgentSource,
            native_key: &'static str,
            supports_interrupt: bool,
        ) -> Self {
            Self {
                kind,
                source,
                native_key,
                supports_interrupt,
                sessions: Mutex::new(BTreeMap::new()),
                recent: Mutex::new(BTreeMap::new()),
                sends: Mutex::new(Vec::new()),
                interrupts: Mutex::new(Vec::new()),
                session_info_calls: Mutex::new(Vec::new()),
                recent_message_calls: Mutex::new(Vec::new()),
                cache_invalidations: AtomicUsize::new(0),
            }
        }
    }

    impl InteractiveHost for MockDualHost {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn agent_source(&self) -> AgentSource {
            self.source
        }
        fn native_id_key(&self) -> &'static str {
            self.native_key
        }
        fn capabilities(&self) -> HostCapabilities {
            HostCapabilities {
                supports_steer: true,
                supports_interrupt: self.supports_interrupt,
                ..Default::default()
            }
        }
        fn session_info<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            self.session_info_calls.lock().unwrap().push(sid.to_owned());
            let found = self.sessions.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
        }
        fn send<'a>(
            &'a self,
            sid: &'a str,
            msg: &'a str,
            mode: SendMode,
        ) -> BoxFuture<'a, Result<()>> {
            self.sends
                .lock()
                .unwrap()
                .push((sid.to_owned(), msg.to_owned(), mode));
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<()>> {
            self.interrupts.lock().unwrap().push(sid.to_owned());
            Box::pin(async { Ok(()) })
        }
        fn recent_messages<'a>(
            &'a self,
            sid: &'a str,
        ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
            self.recent_message_calls
                .lock()
                .unwrap()
                .push(sid.to_owned());
            let found = self.recent.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
        }
        fn invalidate_running_cache(&self) {
            self.cache_invalidations.fetch_add(1, Ordering::SeqCst);
        }
    }

    let now: Timestamp = "2026-12-26T12:30:00Z".parse().unwrap();
    let device: DeviceName = "test-mac".parse().unwrap();
    let other_event = Event {
        seq: 1,
        at: now,
        board: Some("factory".parse().unwrap()),
        task: None,
        actor: "human:owner".into(),
        event_type: EventType::AskAnswered,
        payload: serde_json::json!({}),
    };

    let make_seen = |id: &str, state: AgentState| wakes::Seen {
        agent: Agent {
            id: id.parse().unwrap(),
            handle: id.to_owned(),
            runtime: Runtime::Antigravity,
            device: device.clone(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
            state,
            paused_until: None,
            boards: vec![],
            last_seen: now,
            created_at: now,
        },
        since: now,
        idled: false,
        thread: wakes::ThreadCheck::NotAsked,
        idle_busy_until: None,
    };

    let build_ctx = |home: Home, addr: std::net::SocketAddr| {
        let cfg = Config {
            server: Some(format!("http://{addr}")),
            device: Some(device.clone()),
            ..Config::default()
        };
        let client = Client::new(
            cfg.server.as_deref().unwrap(),
            "test-token".to_owned(),
            None,
            None,
        )
        .unwrap();
        Ctx {
            home,
            config: cfg,
            device: device.clone(),
            repo: crate::identity::RepoInfo::default(),
            known: None,
            client,
        }
    };

    // --- 1. Primary = Orca, Secondary = T3 (supports_interrupt = true) on an ACP device ---
    {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let srv = UsageStubServer::start().await;
        let acp_runner = crate::runner::FakeRunner::new("acp");
        let orca = Arc::new(MockDualHost::new(
            "orca",
            AgentSource::Orca,
            "orca_session_id",
            false,
        ));
        let t3 = Arc::new(MockDualHost::new("t3", AgentSource::T3, "t3_thread", true));
        let t3_agent: AgentId = "t3:th-sec-1".parse().unwrap();

        t3.sessions.lock().unwrap().insert(
            "th-sec-1".into(),
            SessionInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Claude,
                worktree: None,
                runs: Some(2),
                busy: true,
            },
        );
        t3.recent.lock().unwrap().insert(
            "th-sec-1".into(),
            RecentMessages {
                busy: true,
                user: vec![UserMessage {
                    text: "ping from secondary t3".into(),
                    run: Some("r1".into()),
                }],
            },
        );

        let steer_wake = StickyWake {
            id: 301,
            run_id: None,
            agent_id: Some(t3_agent.clone()),
            device: device.clone(),
            kind: "steer".into(),
            payload: serde_json::json!({ "board": "factory", "message": "secondary t3 steer" }),
            created_at: now,
            delivered_at: None,
            expires_at: None,
        };
        let cancel_wake = StickyWake {
            id: 302,
            run_id: None,
            agent_id: Some(t3_agent.clone()),
            device: device.clone(),
            kind: "cancel".into(),
            payload: serde_json::json!({ "board": "factory", "reason": "stop secondary t3" }),
            created_at: now,
            delivered_at: None,
            expires_at: None,
        };
        {
            let mut resps = srv.responses.lock().unwrap();
            resps.insert(
                ("GET".into(), format!("/v1/devices/{device}/wakes")),
                (
                    StatusCode::OK,
                    serde_json::to_value(vec![steer_wake.clone(), cancel_wake.clone()]).unwrap(),
                ),
            );
            resps.insert(
                ("POST".into(), "/v1/wakes/301/ack".into()),
                (StatusCode::OK, serde_json::to_value(&steer_wake).unwrap()),
            );
            resps.insert(
                ("POST".into(), "/v1/wakes/302/ack".into()),
                (StatusCode::OK, serde_json::to_value(&cancel_wake).unwrap()),
            );
        }

        let mut daemon = Daemon::new_headless(build_ctx(home, srv.addr))
            .with_runner(acp_runner.clone())
            .with_interactive_host(Some(Arc::clone(&orca) as Arc<dyn InteractiveHost>))
            .with_extra_interactive_hosts(vec![Arc::clone(&t3) as Arc<dyn InteractiveHost>])
            .with_clock(Arc::new(move || now));

        assert!(daemon.matches_interactive_host_source(AgentSource::Orca));
        assert!(daemon.matches_interactive_host_source(AgentSource::T3));
        assert!(daemon.owns_agent_source(AgentSource::T3));
        assert_eq!(
            daemon.wakeable(Some(&t3_agent), &other_event),
            Some(&t3_agent)
        );

        let seen_ended = make_seen("t3:th-sec-1", AgentState::Ended);
        assert!(seen_ended.needs_thread_check(
            &device,
            daemon.owns_agent_source(seen_ended.agent.id.source()),
        ));
        assert!(matches!(daemon.reach(&seen_ended, now), wakes::Reach::Now));

        // Normal wake -> secondary T3 host
        assert!(matches!(
            daemon
                .send_wake(&t3_agent, "hello secondary t3", SendMode::Auto)
                .await,
            wakes::Sent::Delivered
        ));
        assert_eq!(t3.sends.lock().unwrap().len(), 1);
        assert_eq!(t3.sends.lock().unwrap()[0].0, "th-sec-1");
        assert!(orca.sends.lock().unwrap().is_empty());
        assert!(acp_runner.sends().is_empty());

        // read_messages -> secondary T3 host
        let recent = daemon.read_messages(&t3_agent).await.unwrap().unwrap();
        assert!(recent.busy);
        assert_eq!(recent.user.len(), 1);
        assert_eq!(recent.user[0].text, "ping from secondary t3");
        assert_eq!(
            t3.recent_message_calls.lock().unwrap().as_slice(),
            &["th-sec-1".to_owned()]
        );
        assert!(orca.recent_message_calls.lock().unwrap().is_empty());

        // agent_thread_status -> secondary T3 host
        let status = daemon.agent_thread_status(&t3_agent, None).await.unwrap();
        assert_eq!(status.state, crate::runner::RunnerState::Running);
        assert!(status.runnable);
        assert!(status.busy);
        assert_eq!(status.runs, Some(2));
        assert_eq!(
            t3.session_info_calls.lock().unwrap().as_slice(),
            &["th-sec-1".to_owned()]
        );
        assert!(orca.session_info_calls.lock().unwrap().is_empty());

        // poll_sticky_wakes + execute_cancel_wake -> secondary T3 host
        let cache_before = t3.cache_invalidations.load(Ordering::SeqCst);
        assert_eq!(daemon.poll_sticky_wakes(now).await.unwrap(), 2);
        assert!(t3.cache_invalidations.load(Ordering::SeqCst) > cache_before);
        assert_eq!(t3.sends.lock().unwrap().len(), 2);
        assert!(t3.sends.lock().unwrap()[1].1.contains("secondary t3 steer"));
        assert_eq!(
            t3.interrupts.lock().unwrap().as_slice(),
            &["th-sec-1".to_owned()]
        );
        assert!(orca.sends.lock().unwrap().is_empty());
        assert!(orca.interrupts.lock().unwrap().is_empty());
        assert!(acp_runner.sends().is_empty());
        assert!(acp_runner.cancels().is_empty());
    }

    // --- 2. Primary = T3, Secondary = Orca on an ACP device ---
    {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let srv = UsageStubServer::start().await;
        let acp_runner = crate::runner::FakeRunner::new("acp");
        let t3 = Arc::new(MockDualHost::new("t3", AgentSource::T3, "t3_thread", true));
        let orca = Arc::new(MockDualHost::new(
            "orca",
            AgentSource::Orca,
            "orca_session_id",
            false,
        ));
        let orca_agent: AgentId = "orca:sess-sec-1".parse().unwrap();

        orca.sessions.lock().unwrap().insert(
            "sess-sec-1".into(),
            SessionInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Antigravity,
                worktree: None,
                runs: Some(1),
                busy: false,
            },
        );
        orca.recent.lock().unwrap().insert(
            "sess-sec-1".into(),
            RecentMessages {
                busy: false,
                user: vec![UserMessage {
                    text: "ping from secondary orca".into(),
                    run: None,
                }],
            },
        );

        let steer_wake = StickyWake {
            id: 401,
            run_id: None,
            agent_id: Some(orca_agent.clone()),
            device: device.clone(),
            kind: "steer".into(),
            payload: serde_json::json!({ "board": "factory", "message": "secondary orca steer" }),
            created_at: now,
            delivered_at: None,
            expires_at: None,
        };
        let cancel_wake = StickyWake {
            id: 402,
            run_id: None,
            agent_id: Some(orca_agent.clone()),
            device: device.clone(),
            kind: "cancel".into(),
            payload: serde_json::json!({
                "board": "factory",
                "task_id": "factory-402",
                "reason": "stop secondary orca",
            }),
            created_at: now,
            delivered_at: None,
            expires_at: None,
        };
        {
            let mut resps = srv.responses.lock().unwrap();
            resps.insert(
                ("GET".into(), format!("/v1/devices/{device}/wakes")),
                (
                    StatusCode::OK,
                    serde_json::to_value(vec![steer_wake.clone(), cancel_wake.clone()]).unwrap(),
                ),
            );
            resps.insert(
                ("POST".into(), "/v1/wakes/401/ack".into()),
                (StatusCode::OK, serde_json::to_value(&steer_wake).unwrap()),
            );
            resps.insert(
                ("POST".into(), "/v1/wakes/402/ack".into()),
                (StatusCode::OK, serde_json::to_value(&cancel_wake).unwrap()),
            );
        }

        let mut daemon = Daemon::new_headless(build_ctx(home.clone(), srv.addr))
            .with_runner(acp_runner.clone())
            .with_interactive_host(Some(Arc::clone(&t3) as Arc<dyn InteractiveHost>))
            .with_extra_interactive_hosts(vec![Arc::clone(&orca) as Arc<dyn InteractiveHost>])
            .with_clock(Arc::new(move || now));

        assert!(daemon.matches_interactive_host_source(AgentSource::T3));
        assert!(daemon.matches_interactive_host_source(AgentSource::Orca));
        assert!(daemon.owns_agent_source(AgentSource::Orca));
        assert_eq!(
            daemon.wakeable(Some(&orca_agent), &other_event),
            Some(&orca_agent)
        );

        let seen_ended = make_seen("orca:sess-sec-1", AgentState::Ended);
        assert!(seen_ended.needs_thread_check(
            &device,
            daemon.owns_agent_source(seen_ended.agent.id.source()),
        ));
        assert!(matches!(daemon.reach(&seen_ended, now), wakes::Reach::Now));

        // Normal wake -> secondary Orca host
        assert!(matches!(
            daemon
                .send_wake(&orca_agent, "hello secondary orca", SendMode::Auto)
                .await,
            wakes::Sent::Delivered
        ));
        assert_eq!(orca.sends.lock().unwrap().len(), 1);
        assert_eq!(orca.sends.lock().unwrap()[0].0, "sess-sec-1");
        assert!(t3.sends.lock().unwrap().is_empty());
        assert!(acp_runner.sends().is_empty());

        // read_messages -> secondary Orca host
        let recent = daemon.read_messages(&orca_agent).await.unwrap().unwrap();
        assert!(!recent.busy);
        assert_eq!(recent.user[0].text, "ping from secondary orca");
        assert_eq!(
            orca.recent_message_calls.lock().unwrap().as_slice(),
            &["sess-sec-1".to_owned()]
        );
        assert!(t3.recent_message_calls.lock().unwrap().is_empty());

        // agent_thread_status -> secondary Orca host
        let status = daemon.agent_thread_status(&orca_agent, None).await.unwrap();
        assert_eq!(status.state, crate::runner::RunnerState::Idle);
        assert!(status.runnable);
        assert!(!status.busy);
        assert_eq!(
            orca.session_info_calls.lock().unwrap().as_slice(),
            &["sess-sec-1".to_owned()]
        );
        assert!(t3.session_info_calls.lock().unwrap().is_empty());

        // poll_sticky_wakes + execute_cancel_wake -> secondary Orca host (supports_interrupt=false)
        assert_eq!(daemon.poll_sticky_wakes(now).await.unwrap(), 2);
        assert_eq!(orca.sends.lock().unwrap().len(), 2);
        assert!(
            orca.sends.lock().unwrap()[1]
                .1
                .contains("secondary orca steer")
        );
        assert!(orca.interrupts.lock().unwrap().is_empty());
        assert!(t3.sends.lock().unwrap().is_empty());
        assert!(t3.interrupts.lock().unwrap().is_empty());
        assert!(acp_runner.sends().is_empty());
        assert!(acp_runner.cancels().is_empty());
        let drops_raw = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl"))
            .expect("daemon-drops.jsonl exists");
        let drops: Vec<serde_json::Value> = drops_raw
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(
            drops.iter().any(|d| {
                d["kind"] == "sticky_cancel_unsupported"
                    && d["agent"] == "orca:sess-sec-1"
                    && d["task"] == "factory-402"
            }),
            "expected sticky_cancel_unsupported drop for secondary orca host, got: {drops:?}"
        );

        // execute_cancel_wake directly when secondary Orca supports_interrupt = true
        let orca_interruptible = Arc::new(MockDualHost::new(
            "orca",
            AgentSource::Orca,
            "orca_session_id",
            true,
        ));
        let cancel_wake_2 = StickyWake {
            id: 403,
            run_id: None,
            agent_id: Some(orca_agent.clone()),
            device: device.clone(),
            kind: "cancel".into(),
            payload: serde_json::json!({ "board": "factory", "reason": "interrupt secondary orca" }),
            created_at: now,
            delivered_at: None,
            expires_at: None,
        };
        srv.responses.lock().unwrap().insert(
            ("POST".into(), "/v1/wakes/403/ack".into()),
            (
                StatusCode::OK,
                serde_json::to_value(&cancel_wake_2).unwrap(),
            ),
        );
        daemon = daemon.with_extra_interactive_hosts(vec![
            Arc::clone(&orca_interruptible) as Arc<dyn InteractiveHost>
        ]);
        assert!(daemon.execute_cancel_wake(&cancel_wake_2, now).await);
        assert_eq!(
            orca_interruptible.interrupts.lock().unwrap().as_slice(),
            &["sess-sec-1".to_owned()]
        );
        assert!(t3.interrupts.lock().unwrap().is_empty());
        assert!(acp_runner.cancels().is_empty());
    }

    // --- 3. Managed runner preference (runner.kind() == host.kind()) & skipping kind == "none" ---
    {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let srv = UsageStubServer::start().await;
        let t3_runner = crate::runner::FakeRunner::new("t3");
        t3_runner.set_status(
            "th-managed",
            crate::runner::RunnerStatus {
                state: crate::runner::RunnerState::Running,
                runnable: true,
                busy: true,
                runtime: Some(Runtime::Claude),
                workdir: None,
                runs: Some(3),
                reason: None,
            },
        );
        let t3_host = Arc::new(MockDualHost::new("t3", AgentSource::T3, "t3_thread", true));
        let orca_host = Arc::new(MockDualHost::new(
            "orca",
            AgentSource::Orca,
            "orca_session_id",
            true,
        ));
        let t3_agent: AgentId = "t3:th-managed".parse().unwrap();
        let orca_agent: AgentId = "orca:sess-extra".parse().unwrap();
        let acp_agent: AgentId = "acp:sess-noop".parse().unwrap();

        let daemon = Daemon::new_headless(build_ctx(home.clone(), srv.addr))
            .with_runner(t3_runner.clone())
            .with_interactive_host(Some(Arc::clone(&t3_host) as Arc<dyn InteractiveHost>))
            .with_extra_interactive_hosts(vec![
                Arc::new(NoopHost) as Arc<dyn InteractiveHost>,
                Arc::clone(&orca_host) as Arc<dyn InteractiveHost>,
            ])
            .with_clock(Arc::new(move || now));

        // NoopHost (kind == "none", source == Acp) must be skipped
        assert!(!daemon.matches_interactive_host_source(AgentSource::Acp));
        assert!(
            daemon
                .interactive_host_for_source(AgentSource::Acp)
                .is_none()
        );

        // T3 managed runner preferred over T3 InteractiveHost when runner.kind() == host.kind()
        assert!(matches!(
            daemon
                .send_wake(&t3_agent, "via managed t3 runner", SendMode::Auto)
                .await,
            wakes::Sent::Delivered
        ));
        assert_eq!(t3_runner.sends().len(), 1);
        assert!(t3_host.sends.lock().unwrap().is_empty());

        let t3_status = daemon.agent_thread_status(&t3_agent, None).await.unwrap();
        assert_eq!(t3_status.runs, Some(3));
        assert!(t3_host.session_info_calls.lock().unwrap().is_empty());

        let t3_sticky = StickyWake {
            id: 501,
            run_id: None,
            agent_id: Some(t3_agent.clone()),
            device: device.clone(),
            kind: "steer".into(),
            payload: serde_json::json!({ "message": "managed" }),
            created_at: now,
            delivered_at: None,
            expires_at: None,
        };
        assert!(matches!(
            daemon.resolve_sticky_wake_target(&t3_sticky),
            Some(wakes::StickyWakeTarget::Runner { ref runner, .. }) if runner.kind() == "t3"
        ));

        // Secondary Orca still routes to Orca InteractiveHost even when runner is T3
        assert!(matches!(
            daemon
                .send_wake(&orca_agent, "via secondary orca", SendMode::Auto)
                .await,
            wakes::Sent::Delivered
        ));
        assert_eq!(orca_host.sends.lock().unwrap().len(), 1);
        assert_eq!(t3_runner.sends().len(), 1);

        // Primary NoopHost is also skipped for AgentSource::Acp across all routing helpers
        let acp_runner = crate::runner::FakeRunner::new("acp");
        acp_runner.set_status(
            "sess-noop",
            crate::runner::RunnerStatus {
                state: crate::runner::RunnerState::Idle,
                runnable: true,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: None,
                runs: Some(1),
                reason: None,
            },
        );
        let noop_daemon = Daemon::new_headless(build_ctx(home, srv.addr))
            .with_runner(acp_runner.clone())
            .with_interactive_host(Some(Arc::new(NoopHost) as Arc<dyn InteractiveHost>))
            .with_extra_interactive_hosts(vec![Arc::new(NoopHost) as Arc<dyn InteractiveHost>])
            .with_clock(Arc::new(move || now));

        assert!(!noop_daemon.matches_interactive_host_source(AgentSource::Acp));
        assert!(matches!(
            noop_daemon
                .send_wake(&acp_agent, "via acp runner", SendMode::Auto)
                .await,
            wakes::Sent::Delivered
        ));
        assert_eq!(acp_runner.sends().len(), 1);
        let acp_status = noop_daemon
            .agent_thread_status(&acp_agent, None)
            .await
            .unwrap();
        assert_eq!(acp_status.runs, Some(1));
        assert!(
            noop_daemon
                .read_messages(&acp_agent)
                .await
                .unwrap()
                .is_some()
        );
        let acp_sticky = StickyWake {
            id: 502,
            run_id: None,
            agent_id: Some(acp_agent.clone()),
            device: device.clone(),
            kind: "steer".into(),
            payload: serde_json::json!({ "message": "acp" }),
            created_at: now,
            delivered_at: None,
            expires_at: None,
        };
        assert!(matches!(
            noop_daemon.resolve_sticky_wake_target(&acp_sticky),
            Some(wakes::StickyWakeTarget::Runner { ref runner, .. }) if runner.kind() == "acp"
        ));
    }
}

#[tokio::test]
async fn pause_interrupts_secondary_interruptible_host_and_tracks_secondary_managed_runs() {
    use crate::interactive_host::{HostCapabilities, InteractiveHost, RecentMessages, SessionInfo};
    use futures_util::future::BoxFuture;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;

    struct PauseMockHost {
        kind: &'static str,
        source: AgentSource,
        native_key: &'static str,
        supports_interrupt: bool,
        sessions: Mutex<BTreeMap<String, SessionInfo>>,
        scheduled: Mutex<BTreeSet<String>>,
        links: Mutex<BTreeMap<String, String>>,
        session_info_calls: AtomicUsize,
        interrupted: Mutex<Vec<String>>,
    }

    impl PauseMockHost {
        fn new(
            kind: &'static str,
            source: AgentSource,
            native_key: &'static str,
            supports_interrupt: bool,
        ) -> Self {
            Self {
                kind,
                source,
                native_key,
                supports_interrupt,
                sessions: Mutex::new(BTreeMap::new()),
                scheduled: Mutex::new(BTreeSet::new()),
                links: Mutex::new(BTreeMap::new()),
                session_info_calls: AtomicUsize::new(0),
                interrupted: Mutex::new(Vec::new()),
            }
        }
    }

    impl InteractiveHost for PauseMockHost {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn agent_source(&self) -> AgentSource {
            self.source
        }
        fn native_id_key(&self) -> &'static str {
            self.native_key
        }
        fn capabilities(&self) -> HostCapabilities {
            HostCapabilities {
                supports_interrupt: self.supports_interrupt,
                ..Default::default()
            }
        }
        fn is_scheduled_session(&self, sid: &str) -> bool {
            self.scheduled.lock().unwrap().contains(sid)
        }
        fn session_info<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            self.session_info_calls.fetch_add(1, Ordering::SeqCst);
            let found = self.sessions.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
        }
        fn send<'a>(&'a self, _: &'a str, _: &'a str, _: SendMode) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<()>> {
            self.interrupted.lock().unwrap().push(sid.to_owned());
            Box::pin(async { Ok(()) })
        }
        fn recent_messages<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
            Box::pin(async { Ok(None) })
        }
        fn session_link<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
            let found = self.links.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;
    let t0: Timestamp = "2026-12-26T14:00:00Z".parse().unwrap();
    let t1: Timestamp = "2026-12-26T14:05:00Z".parse().unwrap();
    let t2: Timestamp = "2026-12-26T14:06:00Z".parse().unwrap();
    let board_slug: BoardSlug = "factory".parse().unwrap();

    // Primary Orca cannot interrupt; secondary T3 can interrupt.
    let orca = Arc::new(PauseMockHost::new(
        "orca",
        AgentSource::Orca,
        "orca_session_id",
        false,
    ));
    let t3 = Arc::new(PauseMockHost::new("t3", AgentSource::T3, "t3_thread", true));

    let busy_info = SessionInfo {
        archived: false,
        settled: false,
        pending_requests: 0,
        has_open_pr: false,
        has_watched_pr: false,
        runtime: Runtime::Antigravity,
        worktree: None,
        runs: Some(1),
        busy: true,
    };
    orca.sessions
        .lock()
        .unwrap()
        .insert("orca-root-1".into(), busy_info.clone());
    {
        let mut s = t3.sessions.lock().unwrap();
        s.insert("mcp:t3-busy-1".into(), busy_info.clone());
        s.insert("t3-child-1".into(), busy_info.clone());
        s.insert("mcp:t3-sched-1".into(), busy_info.clone());
        s.insert("mcp:managed-t3-1".into(), busy_info);
    }
    t3.scheduled.lock().unwrap().insert("mcp:t3-sched-1".into());
    t3.links.lock().unwrap().insert(
        "mcp:t3-busy-1".into(),
        "https://t3.example/thread/mcp:t3-busy-1".into(),
    );

    let make_agent = |id: &str, native_key: &str, parent: Option<&str>| {
        let aid: AgentId = id.parse().unwrap();
        Agent {
            id: aid.clone(),
            handle: aid.as_str().to_owned(),
            runtime: Runtime::Antigravity,
            device: "test-mac".parse().unwrap(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::from([(native_key.to_owned(), aid.native().to_owned())]),
            forked_from: None,
            parent_agent: parent.map(|p| p.parse().unwrap()),
            wakeable: Some(true),
            state: AgentState::Running,
            paused_until: None,
            boards: vec![board_slug.clone()],
            last_seen: t0,
            created_at: t0,
        }
    };

    let orca_root = make_agent("orca:orca-root-1", "orca_session_id", None);
    let t3_busy = make_agent("t3:mcp:t3-busy-1", "t3_thread", None);
    let t3_child = make_agent("t3:t3-child-1", "t3_thread", Some("orca:orca-root-1"));
    let t3_sched = make_agent("t3:mcp:t3-sched-1", "t3_thread", None);
    let t3_managed = make_agent("t3:mcp:managed-t3-1", "t3_thread", None);

    let run_id: RunId = "run-t3-1".parse().unwrap();
    let t3_busy_state_path = format!(
        "/v1/agents/{}/state",
        t3_busy.id.as_str().replace(':', "%3A")
    );
    let t3_child_state_path = format!(
        "/v1/agents/{}/state",
        t3_child.id.as_str().replace(':', "%3A")
    );
    let t3_managed_state_path = format!(
        "/v1/agents/{}/state",
        t3_managed.id.as_str().replace(':', "%3A")
    );

    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("GET".to_owned(), "/v1/boards/factory".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!({
                    "slug": "factory",
                    "title": "Factory",
                    "goal": "Ship",
                    "status": "paused",
                    "repos": ["github.com/syz51/agent-board"],
                    "autopilot": true,
                    "coordinator": null,
                    "home_devices": ["test-mac"],
                    "counts": {
                        "open": 0,
                        "doing": 4,
                        "review": 0,
                        "blocked": 0,
                        "done": 0,
                        "dropped": 0,
                        "ready": 0
                    },
                    "open_asks": 0,
                    "paused_at": t1,
                    "created_at": t0,
                    "updated_at": t1
                }),
            ),
        );
        resps.insert(
            ("GET".to_owned(), "/v1/tasks".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!([
                    {
                        "id": "factory-1",
                        "board": "factory",
                        "title": "Orca root work",
                        "body": "b",
                        "acceptance": "a",
                        "status": "doing",
                        "priority": "p2",
                        "owner": orca_root.id,
                        "owner_stale": false,
                        "created_by": orca_root.id,
                        "auto": false,
                        "ready": false,
                        "version": 1,
                        "blockers": [],
                        "created_at": t0,
                        "updated_at": t0
                    },
                    {
                        "id": "factory-2",
                        "board": "factory",
                        "title": "Secondary T3 held work",
                        "body": "b",
                        "acceptance": "a",
                        "status": "doing",
                        "priority": "p2",
                        "owner": t3_busy.id,
                        "owner_stale": false,
                        "created_by": t3_busy.id,
                        "auto": false,
                        "ready": false,
                        "version": 1,
                        "blockers": [],
                        "created_at": t0,
                        "updated_at": t0
                    },
                    {
                        "id": "factory-3",
                        "board": "factory",
                        "title": "Scheduled T3 work",
                        "body": "b",
                        "acceptance": "a",
                        "status": "doing",
                        "priority": "p2",
                        "owner": t3_sched.id,
                        "owner_stale": false,
                        "created_by": t3_sched.id,
                        "auto": false,
                        "ready": false,
                        "version": 1,
                        "blockers": [],
                        "created_at": t0,
                        "updated_at": t0
                    },
                    {
                        "id": "factory-4",
                        "board": "factory",
                        "title": "Managed T3 run work",
                        "body": "b",
                        "acceptance": "a",
                        "status": "doing",
                        "priority": "p2",
                        "owner": t3_managed.id,
                        "owner_stale": false,
                        "created_by": t3_managed.id,
                        "auto": false,
                        "ready": false,
                        "version": 1,
                        "blockers": [],
                        "created_at": t0,
                        "updated_at": t0
                    }
                ]),
            ),
        );
        resps.insert(
            ("GET".to_owned(), "/v1/agents".to_owned()),
            (
                StatusCode::OK,
                serde_json::to_value(vec![
                    orca_root.clone(),
                    t3_busy.clone(),
                    t3_child.clone(),
                    t3_sched.clone(),
                    t3_managed.clone(),
                ])
                .unwrap(),
            ),
        );
        resps.insert(
            ("PATCH".to_owned(), format!("/v1/runs/{run_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": run_id,
                    "board": "factory",
                    "kind": "worker",
                    "state": "cancelled",
                    "runner": "t3",
                    "created_at": t0,
                    "updated_at": t1
                }),
            ),
        );
        for (path, agent) in [
            (t3_busy_state_path.clone(), &t3_busy),
            (t3_child_state_path.clone(), &t3_child),
            (t3_managed_state_path.clone(), &t3_managed),
        ] {
            let mut idle = agent.clone();
            idle.state = AgentState::Idle;
            resps.insert(
                ("POST".to_owned(), path),
                (StatusCode::OK, serde_json::to_value(&idle).unwrap()),
            );
        }
    }

    let cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some("test-mac".parse().unwrap()),
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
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

    let t3_runner = crate::runner::FakeRunner::new("t3");
    let mut daemon = Daemon::new_headless(ctx)
        .with_runner(t3_runner)
        .with_interactive_host(Some(Arc::clone(&orca) as Arc<dyn InteractiveHost>))
        .with_extra_interactive_hosts(vec![Arc::clone(&t3) as Arc<dyn InteractiveHost>])
        .with_clock(Arc::new(move || t1));

    daemon.state.managed_runs.insert(
        run_id.clone(),
        ManagedRun {
            run_id: run_id.clone(),
            board: board_slug.clone(),
            kind: RunKind::Worker,
            task_id: Some("factory-4".parse().unwrap()),
            tasks: vec!["factory-4".parse().unwrap()],
            runner: "t3".to_owned(),
            native_id: Some("mcp:managed-t3-1".to_owned()),
            agent_id: Some(t3_managed.id.clone()),
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 1,
            title: "Managed T3 run".to_owned(),
            started_at: t0,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );

    daemon
        .interrupt_for_paused_board(&board_slug, Some(t1), true, t1)
        .await;

    // Primary non-interruptible Orca host must not be probed or interrupted.
    assert_eq!(orca.session_info_calls.load(Ordering::SeqCst), 0);
    assert!(orca.interrupted.lock().unwrap().is_empty());

    // Secondary interruptible T3 host interrupts direct + delegated held sessions, skips
    // scheduled sessions and threads already cancelled as managed runs.
    let interrupted: BTreeSet<String> = t3.interrupted.lock().unwrap().iter().cloned().collect();
    assert_eq!(
        interrupted,
        BTreeSet::from(["mcp:t3-busy-1".to_owned(), "t3-child-1".to_owned()])
    );

    // PauseInterruptState tracks both secondary managed-run threads and interrupted held sessions.
    let entry = daemon
        .state
        .pause_interrupts
        .get(&board_slug)
        .expect("pause_interrupts entry for factory");
    assert!(entry.runs.contains(&run_id));
    assert!(
        entry.cancelled_run_threads.contains("mcp:managed-t3-1"),
        "secondary interactive host kind must populate cancelled_run_threads on managed-run cancel"
    );
    assert!(entry.threads.contains("mcp:managed-t3-1"));
    assert!(entry.threads.contains("mcp:t3-busy-1"));
    assert!(entry.threads.contains("t3-child-1"));
    assert_eq!(
        entry
            .stopped_threads
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([t3_busy.id.clone(), t3_child.id.clone()])
    );
    let stopped_busy = entry.stopped_threads.get(&t3_busy.id).unwrap();
    assert_eq!(stopped_busy.stopped_at, t1);
    assert!(!stopped_busy.closing_step_ran);
    assert!(stopped_busy.cause.contains("board factory paused"));

    // Persisted pause_interrupts KV matches in-memory state.
    let saved = daemon.db.load_watch_state().unwrap();
    assert_eq!(saved.pause_interrupts.get(&board_slug), Some(entry));

    // Trail Rule records written to runner-cancels.jsonl and daemon-drops.jsonl.
    let cancels = std::fs::read_to_string(home.state_dir().join("runner-cancels.jsonl")).unwrap();
    assert!(cancels.contains("\"runner\":\"t3\""), "{cancels}");
    assert!(
        cancels.contains("\"native_id\":\"mcp:t3-busy-1\""),
        "{cancels}"
    );
    assert!(
        cancels.contains("\"native_id\":\"t3-child-1\""),
        "{cancels}"
    );
    assert!(
        cancels.contains("\"outcome\":\"board_paused_interrupt\""),
        "{cancels}"
    );

    let drops = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap();
    assert!(
        drops.contains("\"kind\":\"board_paused_cancel_run\""),
        "{drops}"
    );
    assert!(
        drops.contains("\"kind\":\"board_paused_interrupt_thread\""),
        "{drops}"
    );
    assert!(drops.contains("\"thread_id\":\"mcp:t3-busy-1\""), "{drops}");
    assert!(drops.contains("\"thread_id\":\"t3-child-1\""), "{drops}");

    // Server stop record posted with thread_link for interrupted secondary session.
    let busy_stop = srv
        .bodies
        .lock()
        .unwrap()
        .iter()
        .find(|(m, p, _)| m == "POST" && p == &t3_busy_state_path)
        .map(|(_, _, b)| b.clone())
        .expect("stop state update for t3:mcp:t3-busy-1");
    assert_eq!(busy_stop["state"], "idle");
    assert_eq!(busy_stop["stop"]["closing_step_ran"], false);
    assert_eq!(
        busy_stop["stop"]["thread_link"],
        "https://t3.example/thread/mcp:t3-busy-1"
    );

    // Resuming queues WakeAbout::Resumed for stopped secondary threads, not cancelled runs.
    daemon.resume_stopped_threads(&board_slug, t2);
    assert!(daemon.state.wakes.contains_key(&t3_busy.id));
    assert!(daemon.state.wakes.contains_key(&t3_child.id));
    assert!(!daemon.state.wakes.contains_key(&t3_managed.id));
}

#[tokio::test]
async fn pause_interrupts_multiple_interruptible_hosts_fetches_board_state_once() {
    use crate::interactive_host::{HostCapabilities, InteractiveHost, RecentMessages, SessionInfo};
    use futures_util::future::BoxFuture;
    use std::sync::Mutex;

    struct SimpleInterruptHost {
        kind: &'static str,
        source: AgentSource,
        native_key: &'static str,
        sessions: Mutex<BTreeMap<String, SessionInfo>>,
        interrupted: Mutex<Vec<String>>,
    }

    impl InteractiveHost for SimpleInterruptHost {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn agent_source(&self) -> AgentSource {
            self.source
        }
        fn native_id_key(&self) -> &'static str {
            self.native_key
        }
        fn capabilities(&self) -> HostCapabilities {
            HostCapabilities {
                supports_interrupt: true,
                ..Default::default()
            }
        }
        fn session_info<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            let found = self.sessions.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(found) })
        }
        fn send<'a>(&'a self, _: &'a str, _: &'a str, _: SendMode) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<()>> {
            self.interrupted.lock().unwrap().push(sid.to_owned());
            Box::pin(async { Ok(()) })
        }
        fn recent_messages<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
            Box::pin(async { Ok(None) })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;
    let t0: Timestamp = "2026-12-26T14:10:00Z".parse().unwrap();
    let t1: Timestamp = "2026-12-26T14:15:00Z".parse().unwrap();
    let board_slug: BoardSlug = "factory".parse().unwrap();

    let busy_info = SessionInfo {
        archived: false,
        settled: false,
        pending_requests: 0,
        has_open_pr: false,
        has_watched_pr: false,
        runtime: Runtime::Antigravity,
        worktree: None,
        runs: Some(1),
        busy: true,
    };

    let primary = Arc::new(SimpleInterruptHost {
        kind: "herder",
        source: AgentSource::Herder,
        native_key: "herder_session",
        sessions: Mutex::new(BTreeMap::from([("h-busy-1".into(), busy_info.clone())])),
        interrupted: Mutex::new(Vec::new()),
    });
    let secondary = Arc::new(SimpleInterruptHost {
        kind: "t3",
        source: AgentSource::T3,
        native_key: "t3_thread",
        sessions: Mutex::new(BTreeMap::from([("t3-busy-2".into(), busy_info)])),
        interrupted: Mutex::new(Vec::new()),
    });

    let make_agent = |id: &str, native_key: &str| {
        let aid: AgentId = id.parse().unwrap();
        Agent {
            id: aid.clone(),
            handle: aid.as_str().to_owned(),
            runtime: Runtime::Antigravity,
            device: "test-mac".parse().unwrap(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::from([(native_key.to_owned(), aid.native().to_owned())]),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
            state: AgentState::Running,
            paused_until: None,
            boards: vec![board_slug.clone()],
            last_seen: t0,
            created_at: t0,
        }
    };
    let h_agent = make_agent("herder:h-busy-1", "herder_session");
    let t3_agent = make_agent("t3:t3-busy-2", "t3_thread");

    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("GET".to_owned(), "/v1/boards/factory".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!({
                    "slug": "factory",
                    "title": "Factory",
                    "goal": "Ship",
                    "status": "paused",
                    "repos": ["github.com/syz51/agent-board"],
                    "autopilot": true,
                    "coordinator": null,
                    "home_devices": ["test-mac"],
                    "counts": {
                        "open": 0,
                        "doing": 2,
                        "review": 0,
                        "blocked": 0,
                        "done": 0,
                        "dropped": 0,
                        "ready": 0
                    },
                    "open_asks": 0,
                    "paused_at": t1,
                    "created_at": t0,
                    "updated_at": t1
                }),
            ),
        );
        resps.insert(
            ("GET".to_owned(), "/v1/tasks".to_owned()),
            (
                StatusCode::OK,
                serde_json::json!([
                    {
                        "id": "factory-1",
                        "board": "factory",
                        "title": "Herder work",
                        "body": "b",
                        "acceptance": "a",
                        "status": "doing",
                        "priority": "p2",
                        "owner": h_agent.id,
                        "owner_stale": false,
                        "created_by": h_agent.id,
                        "auto": false,
                        "ready": false,
                        "version": 1,
                        "blockers": [],
                        "created_at": t0,
                        "updated_at": t0
                    },
                    {
                        "id": "factory-2",
                        "board": "factory",
                        "title": "T3 work",
                        "body": "b",
                        "acceptance": "a",
                        "status": "doing",
                        "priority": "p2",
                        "owner": t3_agent.id,
                        "owner_stale": false,
                        "created_by": t3_agent.id,
                        "auto": false,
                        "ready": false,
                        "version": 1,
                        "blockers": [],
                        "created_at": t0,
                        "updated_at": t0
                    }
                ]),
            ),
        );
        resps.insert(
            ("GET".to_owned(), "/v1/agents".to_owned()),
            (
                StatusCode::OK,
                serde_json::to_value(vec![h_agent.clone(), t3_agent.clone()]).unwrap(),
            ),
        );
        for agent in [&h_agent, &t3_agent] {
            let mut idle = agent.clone();
            idle.state = AgentState::Idle;
            resps.insert(
                (
                    "POST".to_owned(),
                    format!("/v1/agents/{}/state", agent.id.as_str().replace(':', "%3A")),
                ),
                (StatusCode::OK, serde_json::to_value(&idle).unwrap()),
            );
        }
    }

    let cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some("test-mac".parse().unwrap()),
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home,
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };

    let mut daemon = Daemon::new_headless(ctx)
        .with_runner(crate::runner::FakeRunner::new("acp"))
        .with_interactive_host(Some(Arc::clone(&primary) as Arc<dyn InteractiveHost>))
        .with_extra_interactive_hosts(vec![Arc::clone(&secondary) as Arc<dyn InteractiveHost>])
        .with_clock(Arc::new(move || t1));

    daemon
        .interrupt_for_paused_board(&board_slug, None, true, t1)
        .await;

    assert_eq!(
        primary.interrupted.lock().unwrap().as_slice(),
        &["h-busy-1".to_owned()]
    );
    assert_eq!(
        secondary.interrupted.lock().unwrap().as_slice(),
        &["t3-busy-2".to_owned()]
    );
    let entry = daemon
        .state
        .pause_interrupts
        .get(&board_slug)
        .expect("pause_interrupts entry");
    assert_eq!(entry.paused_at, Some(t1));
    assert_eq!(
        entry
            .stopped_threads
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([h_agent.id.clone(), t3_agent.id.clone()])
    );

    // Board, doing tasks, and running agents must each be fetched exactly once across both hosts.
    let bodies = srv.bodies.lock().unwrap();
    let board_gets = bodies
        .iter()
        .filter(|(m, p, _)| m == "GET" && p == "/v1/boards/factory")
        .count();
    let task_gets = bodies
        .iter()
        .filter(|(m, p, _)| m == "GET" && p == "/v1/tasks")
        .count();
    let agent_gets = bodies
        .iter()
        .filter(|(m, p, _)| m == "GET" && p == "/v1/agents")
        .count();
    assert_eq!(board_gets, 1);
    assert_eq!(task_gets, 1);
    assert_eq!(agent_gets, 1);
}

#[tokio::test]
async fn unregistered_config_runners_align_heartbeat_and_claim_and_warn_once_per_daemon() {
    use reachability::test_capture::LogCapture;
    use tracing::Level;
    use tracing::instrument::WithSubscriber as _;

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let repo_dir = dir.path().join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    let repo_key = "github.com/org/demo".to_owned();
    let board_slug: BoardSlug = "factory".parse().unwrap();
    let now = chrono::DateTime::parse_from_rfc3339("2026-12-27T03:00:00Z")
        .unwrap()
        .with_timezone(&Utc);

    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("GET".to_owned(), "/v1/boards".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        resps.insert(
            ("GET".to_owned(), "/v1/runs".to_owned()),
            (StatusCode::OK, serde_json::json!([])),
        );
        resps.insert(
            (
                "PUT".to_owned(),
                "/v1/devices/test-mac/heartbeat".to_owned(),
            ),
            (
                StatusCode::OK,
                serde_json::json!({"name": "test-mac", "status": "online"}),
            ),
        );
        resps.insert(
            ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
            (StatusCode::OK, serde_json::json!({"claimed": []})),
        );
    }

    let mut cfg = Config {
        server: Some(format!("http://{}", srv.addr)),
        device: Some("test-mac".parse().unwrap()),
        dispatch_mode: DispatchMode::Pull,
        runners: vec!["acp".into(), "t3".into(), "bogus".into()],
        ..Config::default()
    };
    cfg.projects.insert(repo_key.clone(), repo_dir.clone());
    std::fs::write(
        home.config_path(),
        format!(
            "server = \"http://{}\"\ndevice = \"test-mac\"\ndispatch_mode = \"pull\"\nrunners = [\"acp\", \"t3\", \"bogus\"]\n\n[projects]\n\"{}\" = {:?}\n",
            srv.addr,
            repo_key,
            repo_dir.display().to_string(),
        ),
    )
    .unwrap();

    let make_daemon = |cfg: Config| {
        let client = Client::new(
            cfg.server.as_deref().unwrap(),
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
        let mut d = Daemon::new_headless(ctx)
            .with_runner(crate::runner::FakeRunner::new("acp"))
            .with_clock(Arc::new(move || now));
        d.set_dispatch_claim_supported(true);
        d
    };

    let (capture, subscriber) = LogCapture::new();
    let mut daemon = make_daemon(cfg.clone());
    async {
        // Heartbeats and dispatch/claim advertise the exact same intersected runner set.
        let hb = daemon.build_heartbeat_at(now);
        assert_eq!(hb.runners, vec!["acp", "deterministic"]);
        assert_eq!(
            daemon.available_claim_runners(now),
            vec!["acp", "deterministic"]
        );

        // Multiple heartbeats, claim polls, and active_acp_auth_backoff checks must not repeat WARNs.
        for i in 0..4 {
            let t = now + TimeDelta::seconds(i);
            assert!(daemon.send_heartbeat(t).await.unwrap());
            daemon.reconcile(t).await.unwrap();
            let _ = daemon.active_acp_auth_backoff(t);
        }

        // Even with an active ACP auth backoff, repeated active_acp_auth_backoff checks emit no new WARNs.
        let _ = daemon.record_runner_auth_backoff(
            &board_slug,
            None,
            None,
            "acp",
            "-32000: Authentication required",
            now,
        );
        for i in 1..=3 {
            assert!(
                daemon
                    .active_acp_auth_backoff(now + TimeDelta::seconds(i))
                    .is_some()
            );
        }
    }
    .with_subscriber(subscriber)
    .await;

    // Verify wire payloads sent to /heartbeat and /dispatch/claim match and omit unregistered runners.
    {
        let bodies = srv.bodies.lock().unwrap();
        let hb_runners: Vec<serde_json::Value> = bodies
            .iter()
            .filter(|(m, p, _)| m == "PUT" && p == "/v1/devices/test-mac/heartbeat")
            .map(|(_, _, b)| b["runners"].clone())
            .collect();
        let claim_runners: Vec<serde_json::Value> = bodies
            .iter()
            .filter(|(m, p, _)| m == "POST" && p == "/v1/dispatch/claim")
            .map(|(_, _, b)| b["runners"].clone())
            .collect();
        assert_eq!(hb_runners.len(), 4);
        assert_eq!(claim_runners.len(), 4);
        for r in hb_runners.iter().chain(claim_runners.iter()) {
            assert_eq!(*r, serde_json::json!(["acp", "deterministic"]));
        }
    }

    let runner_warns: Vec<String> = capture
        .messages_at(Level::WARN)
        .into_iter()
        .filter(|m| m.contains("config.toml lists runner"))
        .collect();
    assert_eq!(
        runner_warns.len(),
        2,
        "expected exactly one WARN per unregistered runner (t3, bogus): {runner_warns:?}"
    );
    assert!(runner_warns.iter().any(|m| m.contains("\"t3\"")));
    assert!(runner_warns.iter().any(|m| m.contains("\"bogus\"")));

    // Editing config.toml to add a new unregistered runner warns once for the new runner only.
    std::fs::write(
        home.config_path(),
        format!(
            "server = \"http://{}\"\ndevice = \"test-mac\"\ndispatch_mode = \"pull\"\nrunners = [\"acp\", \"t3\", \"bogus\", \"extra\"]\n\n[projects]\n\"{}\" = {:?}\n",
            srv.addr,
            repo_key,
            repo_dir.display().to_string(),
        ),
    )
    .unwrap();
    let (reload_capture, reload_sub) = LogCapture::new();
    tracing::subscriber::with_default(reload_sub, || {
        daemon.reload_config();
        let _ = daemon.build_heartbeat_at(now);
        let _ = daemon.available_claim_runners(now);
    });
    let reload_warns: Vec<String> = reload_capture
        .messages_at(Level::WARN)
        .into_iter()
        .filter(|m| m.contains("config.toml lists runner"))
        .collect();
    assert_eq!(
        reload_warns.len(),
        1,
        "reload should warn once for newly added runner only: {reload_warns:?}"
    );
    assert!(reload_warns[0].contains("\"extra\""));

    // A separate Daemon instance maintains its own deduplication state and warns once too.
    let (second_capture, second_sub) = LogCapture::new();
    let second_daemon = make_daemon(cfg);
    tracing::subscriber::with_default(second_sub, || {
        let _ = second_daemon.build_heartbeat_at(now);
        let _ = second_daemon.available_claim_runners(now);
        let _ = second_daemon.build_heartbeat_at(now);
    });
    let second_warns: Vec<String> = second_capture
        .messages_at(Level::WARN)
        .into_iter()
        .filter(|m| m.contains("config.toml lists runner"))
        .collect();
    assert_eq!(
        second_warns.len(),
        2,
        "separate daemon instance should warn once per unregistered runner: {second_warns:?}"
    );
}

#[test]
fn clip_run_reason_sanitizes_control_characters_and_preserves_clipping() {
    // Disallowed C0/DEL/C1 control characters become spaces; \n, \r, \t stay intact.
    let raw = "\x1b[31mfatal\x1b[0m: stderr\0tail\x07\x08\x7f\u{0085}\u{009b}\n\tline2\r\n";
    let cleaned = clip_run_reason(raw);
    assert_eq!(cleaned, " [31mfatal [0m: stderr tail     \n\tline2\r\n");
    assert!(
        cleaned
            .chars()
            .all(|c| !c.is_control() || matches!(c, '\n' | '\r' | '\t'))
    );

    // Exactly 500 characters are sanitized without truncation.
    let exact = format!("\x1b{}", "a".repeat(499));
    let exact_out = clip_run_reason(&exact);
    assert_eq!(exact_out.chars().count(), 500);
    assert_eq!(exact_out, format!(" {}", "a".repeat(499)));

    // Over 500 characters (with multi-byte UTF-8 and control bytes) clips to 499 + '…'.
    let over = format!("\x1b[31m{}é\0tail", "x".repeat(520));
    let over_out = clip_run_reason(&over);
    assert_eq!(over_out.chars().count(), 500);
    assert!(over_out.ends_with('…'));
    assert!(over_out.starts_with(" [31m"));
    assert!(
        over_out
            .chars()
            .all(|c| !c.is_control() || matches!(c, '\n' | '\r' | '\t'))
    );
}

#[tokio::test]
async fn terminal_run_patch_and_pending_sync_sanitize_control_characters_against_real_server() {
    use crate::runner::{FakeRunner, RunnerStatus};
    use board_proto::{CreateBoard, CreateRun, RegisterAgent, RunOrigin};
    use board_server::{AppState, Db, ManualClock, ServerConfig};
    use tokio::net::TcpListener;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server.db");
    let db = Db::open(&db_path).unwrap();
    let now: Timestamp = "2026-12-28T16:55:00Z".parse().unwrap();
    let clock = Arc::new(ManualClock::new(now));
    let state = AppState::new(db, &ServerConfig::new(db_path), clock);
    let dev: DeviceName = "test-mac".parse().unwrap();
    let token = state.create_device(&dev, true).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let dispatch_agent: AgentId = format!("dispatch:{dev}").parse().unwrap();
    let client = Client::new(&base_url, token.clone(), Some(dispatch_agent.clone()), None).unwrap();
    client
        .register(&RegisterAgent {
            id: dispatch_agent.clone(),
            device: dev.clone(),
            runtime: Runtime::Antigravity,
            role: AgentRole::Coordinator,
            repo: None,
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

    let board: BoardSlug = "factory".parse().unwrap();
    client
        .create_board(&CreateBoard {
            slug: board.clone(),
            title: "Factory".into(),
            goal: String::new(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let create_run_in_state = |target_state: RunState| {
        let client = client.clone();
        let board = board.clone();
        let dev = dev.clone();
        async move {
            let run = client
                .create_run(&CreateRun {
                    board: Some(board),
                    task_id: None,
                    kind: RunKind::Worker,
                    origin: RunOrigin::Managed,
                    runner: "acp".to_owned(),
                    agent_id: None,
                    device: dev,
                    worktree_branch: None,
                    cwd: None,
                    title: Some("control-char sanitization test".to_owned()),
                    attach_hint: None,
                    policy_version: None,
                    cost_units: 1,
                    conflict_keys: vec![],
                    state: None,
                    lease_ttl_secs: Some(300),
                    lease_expires_at: None,
                })
                .await
                .unwrap();
            client
                .update_run(
                    &run.id,
                    &UpdateRun {
                        state: Some(RunState::Leased),
                        ..UpdateRun::default()
                    },
                )
                .await
                .unwrap();
            if target_state == RunState::Running {
                client
                    .update_run(
                        &run.id,
                        &UpdateRun {
                            state: Some(RunState::Running),
                            ..UpdateRun::default()
                        },
                    )
                    .await
                    .unwrap();
            }
            run.id
        }
    };

    let run_renew = create_run_in_state(RunState::Running).await;
    let run_renew_ctrl_only = create_run_in_state(RunState::Running).await;
    let run_direct = create_run_in_state(RunState::Running).await;
    let run_direct_fallback = create_run_in_state(RunState::Leased).await;
    let run_pending = create_run_in_state(RunState::Running).await;
    let run_pending_fallback = create_run_in_state(RunState::Leased).await;

    let home = Home::at(dir.path().join("home"));
    let ctx = Ctx {
        home,
        config: Config {
            server: Some(base_url.clone()),
            device: Some(dev.clone()),
            dispatch_mode: DispatchMode::Pull,
            ..Config::default()
        },
        device: dev.clone(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client: client.clone(),
    };
    let mut daemon = Daemon::new(ctx, T3Cli::locate(None));
    let fake = Arc::new(FakeRunner::new("acp"));

    // 1. ACP RunnerStatus.reason containing ANSI escapes, NUL, BEL, DEL, and \n/\t settles
    //    cleanly through `renew_runs` -> `patch_run_terminal` against real server validation.
    let stderr_reason = "\x1b[31mfatal:\x1b[0m stderr\0tail\x07\x7f\n\tline2";
    fake.set_status(
        "sess-ansi",
        RunnerStatus {
            state: RunnerState::Failed,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(dir.path().to_path_buf()),
            runs: Some(1),
            reason: Some(stderr_reason.to_owned()),
        },
    );
    fake.set_status(
        "sess-ctrl-only",
        RunnerStatus {
            state: RunnerState::Failed,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(dir.path().to_path_buf()),
            runs: Some(1),
            reason: Some("\x1b\0\x07".to_owned()),
        },
    );
    daemon.runners.register(fake);

    for (rid, sid) in [
        (&run_renew, "sess-ansi"),
        (&run_renew_ctrl_only, "sess-ctrl-only"),
    ] {
        let managed = ManagedRun {
            run_id: rid.clone(),
            board: board.clone(),
            kind: RunKind::Worker,
            task_id: None,
            tasks: vec![],
            runner: "acp".to_owned(),
            native_id: Some(sid.to_owned()),
            agent_id: Some(format!("antigravity:{sid}").parse().unwrap()),
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: Some(dir.path().to_path_buf()),
            branch: None,
            cost_units: 1,
            title: format!("test {rid}"),
            started_at: now - TimeDelta::seconds(30),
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

    daemon.renew_runs(now).await.unwrap();

    let srv_renew = client.get_run(&run_renew).await.unwrap();
    assert_eq!(srv_renew.state, RunState::Failed);
    assert_eq!(
        srv_renew.reason.as_deref(),
        Some(" [31mfatal: [0m stderr tail  \n\tline2")
    );
    let local_renew = daemon
        .db
        .get_local_run(run_renew.as_str())
        .unwrap()
        .unwrap();
    assert_eq!(local_renew.state, LocalRunState::Failed);
    assert!(
        parse_pending_terminal_sync(local_renew.meta_json.as_deref()).is_none(),
        "renew_runs should settle without deferring pending_terminal_sync"
    );

    let srv_ctrl_only = client.get_run(&run_renew_ctrl_only).await.unwrap();
    assert_eq!(srv_ctrl_only.state, RunState::Failed);
    assert_eq!(
        srv_ctrl_only.reason.as_deref(),
        Some("runner reported failed state")
    );

    // 2. Direct `patch_run_terminal` defensively sanitizes and clips raw caller reasons
    //    on both the primary PATCH and the InvalidTransition fallback PATCH.
    let overlong_raw = format!("\x1b[33mwarn\0{}", "z".repeat(520));
    let settled_direct = daemon
        .patch_run_terminal(
            &run_direct,
            RunState::Running,
            RunState::Failed,
            Some(overlong_raw.clone()),
            None,
        )
        .await
        .unwrap();
    assert_eq!(settled_direct, RunState::Failed);
    let srv_direct = client.get_run(&run_direct).await.unwrap();
    assert_eq!(srv_direct.state, RunState::Failed);
    let direct_reason = srv_direct.reason.as_deref().unwrap();
    assert_eq!(direct_reason.chars().count(), 500);
    assert!(direct_reason.starts_with(" [33mwarn "));
    assert!(direct_reason.ends_with('…'));

    let settled_direct_fb = daemon
        .patch_run_terminal(
            &run_direct_fallback,
            RunState::Running,
            RunState::Preempted,
            Some("preempt\x1b[0m\0reason".to_owned()),
            None,
        )
        .await
        .unwrap();
    assert_eq!(settled_direct_fb, RunState::Orphaned);
    let srv_direct_fb = client.get_run(&run_direct_fallback).await.unwrap();
    assert_eq!(srv_direct_fb.state, RunState::Orphaned);
    assert_eq!(srv_direct_fb.reason.as_deref(), Some("preempt [0m reason"));

    // 3. Pre-existing persisted `PendingTerminalSync` rows with raw control bytes settle
    //    cleanly through `reconcile_stale_local_runs` -> `retry_pending_terminal_sync`
    //    (both primary PATCH and InvalidTransition fallback PATCH).
    for (rid, desired_state, raw_reason) in [
        (
            &run_pending,
            RunState::Failed,
            "persisted \x1b[31merr\x1b[0m\0\x07\u{009b}",
        ),
        (
            &run_pending_fallback,
            RunState::Preempted,
            "persisted fallback\x1b[32mok\x1b[0m\0",
        ),
    ] {
        daemon
            .db
            .upsert_local_run(&LocalRunRecord {
                run_id: rid.as_str().to_owned(),
                task_id: None,
                board: board.clone(),
                kind: "worker".to_owned(),
                runner: "acp".to_owned(),
                session_id: None,
                worktree_path: None,
                branch: None,
                cost_units: 1,
                pid: None,
                process_identity: None,
                state: LocalRunState::Running,
                lease_expires_at: Some(now + TimeDelta::minutes(2)),
                created_at: now - TimeDelta::seconds(30),
                updated_at: now - TimeDelta::seconds(10),
                meta_json: None,
            })
            .unwrap();
        let pending_val = serde_json::to_value(PendingTerminalSync {
            server_state: desired_state,
            local_state: LocalRunState::Failed,
            reason: Some(raw_reason.to_owned()),
            outcome: None,
        })
        .unwrap();
        daemon
            .db
            .record_local_run_pending_terminal_sync(rid.as_str(), &pending_val, true, now)
            .unwrap();
    }

    daemon.reconcile_stale_local_runs(now).await;

    let srv_pending = client.get_run(&run_pending).await.unwrap();
    assert_eq!(srv_pending.state, RunState::Failed);
    assert_eq!(
        srv_pending.reason.as_deref(),
        Some("persisted  [31merr [0m   ")
    );
    let local_pending = daemon
        .db
        .get_local_run(run_pending.as_str())
        .unwrap()
        .unwrap();
    assert_eq!(local_pending.state, LocalRunState::Failed);

    let srv_pending_fb = client.get_run(&run_pending_fallback).await.unwrap();
    assert_eq!(srv_pending_fb.state, RunState::Orphaned);
    assert_eq!(
        srv_pending_fb.reason.as_deref(),
        Some("persisted fallback [32mok [0m ")
    );
    let local_pending_fb = daemon
        .db
        .get_local_run(run_pending_fallback.as_str())
        .unwrap()
        .unwrap();
    assert_eq!(local_pending_fb.state, LocalRunState::Failed);

    let active_after = daemon.db.list_active_local_runs().unwrap();
    assert!(
        active_after.is_empty(),
        "settled pending_terminal_sync rows must not remain active for retry: {active_after:?}"
    );

    server_handle.abort();
}

#[tokio::test]
async fn worker_blocked_wait_with_guards_sticky_wakes_quota_pause_and_lookup_errors() {
    let srv = UsageStubServer::start().await;
    let now: Timestamp = "2026-12-29T12:00:00Z".parse().unwrap();
    let device: DeviceName = "test-mac".parse().unwrap();
    let run_id: RunId = "run-worker-guard-1".parse().unwrap();
    let task_id: TaskId = "vps-579".parse().unwrap();
    let agent_id: AgentId = "antigravity:worker-guard-1".parse().unwrap();
    let agent_path = format!("/v1/agents/{}", agent_id.as_str().replace(':', "%3A"));
    let wakes_path = format!("/v1/devices/{device}/wakes");

    let task_detail_json = serde_json::json!({
        "task": {
            "id": task_id,
            "board": "vps",
            "title": "Paused task",
            "body": "b",
            "acceptance": "a",
            "status": "blocked",
            "blocked_reason": "paused",
            "priority": "p2",
            "owner": agent_id,
            "owner_stale": false,
            "created_by": agent_id,
            "auto": false,
            "ready": false,
            "version": 2,
            "blockers": [],
            "created_at": now - TimeDelta::minutes(10),
            "updated_at": now - TimeDelta::minutes(5)
        },
        "notes": [],
        "evidence": [],
        "blocks": [],
        "children": [],
        "asks": [],
        "history": []
    });
    let make_agent_json = |state: &str, paused_until: Option<Timestamp>| {
        serde_json::json!({
            "id": agent_id,
            "handle": "ag:w1",
            "runtime": "antigravity",
            "device": device,
            "role": "worker",
            "native_ids": {},
            "state": state,
            "paused_until": paused_until,
            "boards": ["vps"],
            "last_seen": now - TimeDelta::minutes(1),
            "created_at": now - TimeDelta::minutes(10)
        })
    };

    let client = Client::new(&format!("http://{}", srv.addr), "tok".into(), None, None).unwrap();

    // 1. Sticky wake lookup failure (500) must fail safe to `Waiting`.
    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("GET".to_owned(), format!("/v1/tasks/{task_id}")),
            (StatusCode::OK, task_detail_json.clone()),
        );
        resps.insert(
            ("GET".to_owned(), wakes_path.clone()),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                serde_json::json!({ "code": "internal", "message": "db busy" }),
            ),
        );
        resps.insert(
            ("GET".to_owned(), agent_path.clone()),
            (StatusCode::OK, make_agent_json("idle", None)),
        );
    }
    assert_eq!(
        wakes::worker_blocked_wait_with(&client, &device, &run_id, &task_id, &agent_id, now).await,
        wakes::WorkerBlockedWait::Waiting,
        "wakes lookup error must fail safe to Waiting"
    );

    // 2. Pending `answered` sticky wake matching `run_id` -> `Waiting`.
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), wakes_path.clone()),
        (
            StatusCode::OK,
            serde_json::json!([
                {
                    "id": 10,
                    "run_id": run_id,
                    "agent_id": null,
                    "device": device,
                    "kind": "answered",
                    "payload": { "ask_id": 1, "answer": "Resume" },
                    "created_at": now - TimeDelta::seconds(5),
                    "delivered_at": null,
                    "expires_at": null
                }
            ]),
        ),
    );
    assert_eq!(
        wakes::worker_blocked_wait_with(&client, &device, &run_id, &task_id, &agent_id, now).await,
        wakes::WorkerBlockedWait::Waiting,
        "pending answered sticky wake for run_id must keep worker Waiting"
    );

    // 3. Pending `steer` sticky wake matching `agent_id` (null `run_id`) -> `Waiting`.
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), wakes_path.clone()),
        (
            StatusCode::OK,
            serde_json::json!([
                {
                    "id": 11,
                    "run_id": null,
                    "agent_id": agent_id,
                    "device": device,
                    "kind": "steer",
                    "payload": { "message": "check state" },
                    "created_at": now - TimeDelta::seconds(3),
                    "delivered_at": null,
                    "expires_at": now + TimeDelta::minutes(5)
                }
            ]),
        ),
    );
    assert_eq!(
        wakes::worker_blocked_wait_with(&client, &device, &run_id, &task_id, &agent_id, now).await,
        wakes::WorkerBlockedWait::Waiting,
        "pending steer sticky wake for agent_id must keep worker Waiting"
    );

    // 4. Only `cancel` and expired wakes present, but agent lookup fails (500) -> fail safe `Waiting`.
    {
        let mut resps = srv.responses.lock().unwrap();
        resps.insert(
            ("GET".to_owned(), wakes_path.clone()),
            (
                StatusCode::OK,
                serde_json::json!([
                    {
                        "id": 12,
                        "run_id": run_id,
                        "agent_id": agent_id,
                        "device": device,
                        "kind": "cancel",
                        "payload": {},
                        "created_at": now - TimeDelta::seconds(5),
                        "delivered_at": null,
                        "expires_at": null
                    },
                    {
                        "id": 13,
                        "run_id": run_id,
                        "agent_id": agent_id,
                        "device": device,
                        "kind": "steer",
                        "payload": {},
                        "created_at": now - TimeDelta::minutes(5),
                        "delivered_at": null,
                        "expires_at": now - TimeDelta::seconds(1)
                    }
                ]),
            ),
        );
        resps.insert(
            ("GET".to_owned(), agent_path.clone()),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                serde_json::json!({ "code": "internal", "message": "agent lookup failed" }),
            ),
        );
    }
    assert_eq!(
        wakes::worker_blocked_wait_with(&client, &device, &run_id, &task_id, &agent_id, now).await,
        wakes::WorkerBlockedWait::Waiting,
        "agent lookup error must fail safe to Waiting"
    );

    // 5. Agent `paused` or `ended` with future `paused_until > now` -> `Waiting`.
    for state in ["paused", "ended"] {
        srv.responses.lock().unwrap().insert(
            ("GET".to_owned(), agent_path.clone()),
            (
                StatusCode::OK,
                make_agent_json(state, Some(now + TimeDelta::hours(1))),
            ),
        );
        assert_eq!(
            wakes::worker_blocked_wait_with(&client, &device, &run_id, &task_id, &agent_id, now)
                .await,
            wakes::WorkerBlockedWait::Waiting,
            "agent state={state} with future paused_until must keep worker Waiting"
        );
    }

    // 6. Agent `paused` with past `paused_until <= now` -> `PausedNoOpenAsk`.
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), agent_path.clone()),
        (
            StatusCode::OK,
            make_agent_json("paused", Some(now - TimeDelta::seconds(1))),
        ),
    );
    assert!(
        matches!(
            wakes::worker_blocked_wait_with(&client, &device, &run_id, &task_id, &agent_id, now)
                .await,
            wakes::WorkerBlockedWait::PausedNoOpenAsk { .. }
        ),
        "expired paused_until must allow PausedNoOpenAsk"
    );

    // 7. Agent 404 (`not_found`) with no pending wakes -> `PausedNoOpenAsk`.
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), agent_path.clone()),
        (
            StatusCode::NOT_FOUND,
            serde_json::json!({ "code": "not_found", "message": "no agent" }),
        ),
    );
    assert!(
        matches!(
            wakes::worker_blocked_wait_with(&client, &device, &run_id, &task_id, &agent_id, now)
                .await,
            wakes::WorkerBlockedWait::PausedNoOpenAsk { .. }
        ),
        "404 agent lookup with no pending wakes must allow PausedNoOpenAsk"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn follow_heartbeats_stay_online_during_hung_archive_and_slow_reconcile() {
    use axum::{
        Router,
        routing::{get, put},
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    // 1. A slow/hung transcript archive command runs in the background archive worker and must
    //    NOT stall `Daemon::follow` heartbeats, and its process group must be killed on shutdown.
    let hb_hits = Arc::new(AtomicUsize::new(0));
    let boards_delay = Arc::new(AtomicBool::new(false));
    let boards_entered = Arc::new(tokio::sync::Notify::new());
    let boards_release = Arc::new(tokio::sync::Notify::new());

    let hb_hits_srv = Arc::clone(&hb_hits);
    let boards_delay_srv = Arc::clone(&boards_delay);
    let boards_entered_srv = Arc::clone(&boards_entered);
    let boards_release_srv = Arc::clone(&boards_release);

    let app = Router::new()
        .route(
            "/v1/events",
            get(|| async {
                let body = futures_util::stream::pending::<Result<String, std::io::Error>>();
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "text/event-stream")
                    .body(axum::body::Body::from_stream(body))
                    .unwrap()
            }),
        )
        .route(
            "/v1/boards",
            get(move || {
                let delay = Arc::clone(&boards_delay_srv);
                let entered = Arc::clone(&boards_entered_srv);
                let release = Arc::clone(&boards_release_srv);
                async move {
                    if delay.load(Ordering::SeqCst) {
                        entered.notify_waiters();
                        release.notified().await;
                    }
                    (StatusCode::OK, axum::Json(serde_json::json!([])))
                }
            }),
        )
        .route(
            "/v1/devices/{device}/heartbeat",
            put(move || {
                let hits = Arc::clone(&hb_hits_srv);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        axum::Json(serde_json::json!({
                            "name": "test-mac",
                            "online": true,
                            "status": "online",
                            "last_seen": "2026-12-30T09:00:00Z",
                            "role": "runner",
                            "drain": false
                        })),
                    )
                }
            }),
        )
        .route(
            "/v1/devices/{device}/wakes",
            get(|| async { (StatusCode::OK, axum::Json(serde_json::json!([]))) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.state_dir().join("transcripts")).unwrap();
    let pid_file = dir.path().join("archive_pids.txt");
    let run_id: RunId = "run-999999999999999999999999".parse().unwrap();
    let transcript_file = state::transcript_path(&home, run_id.as_str());
    std::fs::write(&transcript_file, b"{\"seq\":1}\n").unwrap();

    let script = format!(
        "sleep 30 &\n\
         child=$!\n\
         printf '%s %s\\n' \"$$\" \"$child\" > \"{tmp}\"\n\
         mv \"{tmp}\" \"{pid}\"\n\
         wait\n",
        tmp = dir.path().join("archive_pids.tmp").display(),
        pid = pid_file.display(),
    );
    let archive_cfg = ArchiveConfig {
        enabled: true,
        command: Some(vec!["sh".into(), "-c".into(), script]),
        fetch_command: None,
        uri_prefix: Some("s3://archive-bucket/runs".into()),
        timeout_secs: Some(30),
    };
    let cfg = Config {
        server: Some(format!("http://{addr}")),
        device: Some("test-mac".parse().unwrap()),
        archive: Some(archive_cfg),
        ..Config::default()
    };
    let client = Client::new(
        &format!("http://{addr}"),
        "tok".into(),
        None,
        Some(Duration::from_secs(5)),
    )
    .unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config: cfg,
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client: client.clone(),
    };
    let mut daemon = Daemon::new_headless(ctx);
    daemon.timing = Timing {
        reconcile_every: Duration::from_secs(60),
        local_interactive_sync_every: Duration::from_secs(60),
        flush_every: Duration::from_millis(50),
        heartbeat_every: Duration::from_millis(40),
        stop_budget: Duration::from_millis(200),
        ..Timing::default()
    };
    assert!(daemon.enqueue_transcript_archive(
        &run_id,
        Some("agent-board".parse().unwrap()),
        (daemon.clock)()
    ));

    let (stopper, mut shutdown) = Shutdown::manual();
    let hb_ref = Arc::clone(&hb_hits);
    let pid_file_ref = pid_file.clone();
    let driver = async move {
        // Wait until the hung archive command has actually spawned its sleeping grandchild.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !pid_file_ref.is_file() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "background archive worker did not launch archive command"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let baseline = hb_ref.load(Ordering::SeqCst);
        let hb_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while hb_ref.load(Ordering::SeqCst) < baseline + 4 {
            assert!(
                tokio::time::Instant::now() < hb_deadline,
                "heartbeats stalled while hung archive command was running (count={})",
                hb_ref.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        stopper.stop();
    };
    let (res, ()) = tokio::join!(daemon.follow(&mut shutdown), driver);
    res.unwrap();

    // Shutdown must have cancelled the background archive worker and killed its process group.
    let pids_text = std::fs::read_to_string(&pid_file).unwrap();
    let mut parts = pids_text.split_whitespace();
    let sh_pid: u32 = parts.next().unwrap().parse().unwrap();
    let grandchild_pid: u32 = parts.next().unwrap().parse().unwrap();
    let kill_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while (crate::process_identity::raw_process_exists(grandchild_pid)
        || crate::process_identity::raw_process_group_exists(sh_pid))
        && tokio::time::Instant::now() < kill_deadline
    {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        !crate::process_identity::raw_process_exists(grandchild_pid),
        "grandchild pid {grandchild_pid} survived Daemon::follow shutdown"
    );

    // 2. While `Step::Reconcile` blocks inside `GET /v1/boards`, the background heartbeat
    //    keepalive continues sending heartbeats so the device never falsely flips to `asleep`.
    hb_hits.store(0, Ordering::SeqCst);
    boards_delay.store(true, Ordering::SeqCst);
    let dir2 = tempfile::tempdir().unwrap();
    let ctx2 = Ctx {
        home: Home::at(dir2.path().join("home")),
        config: Config {
            server: Some(format!("http://{addr}")),
            device: Some("test-mac".parse().unwrap()),
            ..Config::default()
        },
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };
    let mut daemon2 = Daemon::new_headless(ctx2);
    daemon2.timing = Timing {
        reconcile_every: Duration::from_secs(60),
        local_interactive_sync_every: Duration::from_secs(60),
        flush_every: Duration::from_secs(60),
        heartbeat_every: Duration::from_millis(40),
        reconcile_budget: Duration::from_secs(5),
        stop_budget: Duration::from_millis(200),
        ..Timing::default()
    };
    let (stopper2, mut shutdown2) = Shutdown::manual();
    let hb_ref2 = Arc::clone(&hb_hits);
    let entered_ref = Arc::clone(&boards_entered);
    let release_ref = Arc::clone(&boards_release);
    let driver2 = async move {
        tokio::time::timeout(Duration::from_secs(2), entered_ref.notified())
            .await
            .expect("reconcile entered GET /v1/boards");
        // Initial heartbeat was #1; while reconcile remains blocked in GET /v1/boards, the
        // keepalive task (interval 1.5 * 40ms = 60ms) must send at least 2 more heartbeats.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while hb_ref2.load(Ordering::SeqCst) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "heartbeat keepalive did not fire while reconcile was blocked (count={})",
                hb_ref2.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        release_ref.notify_waiters();
        stopper2.stop();
    };
    let (res2, ()) = tokio::join!(daemon2.follow(&mut shutdown2), driver2);
    res2.unwrap();
    srv_task.abort();
}

#[test]
fn reload_config_propagates_telemetry_and_schedules_to_config_tx() {
    use crate::daemon::reachability::test_capture::LogCapture;
    use tracing::Level;

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let cfg = Config {
        server: Some("http://127.0.0.1:1".to_owned()),
        device: Some("test-mac".parse().unwrap()),
        ..Config::default()
    };
    let client = Client::new(
        cfg.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config: cfg.clone(),
        device: "test-mac".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };
    let mut daemon = Daemon::new_headless(ctx);
    let (tx, rx) = tokio::sync::watch::channel(cfg);
    daemon.config_tx = Some(tx);

    assert!(rx.borrow().telemetry.is_none());
    assert!(rx.borrow().schedules.is_none());

    // 1. Adding [telemetry] and [schedules] updates both daemon config and config_tx subscribers.
    std::fs::write(
        home.config_path(),
        r#"
server = "http://127.0.0.1:1"
device = "test-mac"

[telemetry]
enabled = true
interval_secs = 45
tailscale = true
launchd_services = ["com.example.svc"]

[schedules]
enabled = true
launchd = true
crontab = true
"#,
    )
    .unwrap();
    let (capture1, sub1) = LogCapture::new();
    tracing::subscriber::with_default(sub1, || {
        daemon.reload_config();
    });

    let snap1 = rx.borrow().clone();
    let tel1 = snap1.telemetry.as_ref().expect("telemetry propagated");
    assert!(tel1.enabled);
    assert_eq!(tel1.interval_secs, 45);
    assert!(tel1.tailscale);
    assert_eq!(tel1.launchd_services, vec!["com.example.svc"]);
    let sched1 = snap1.schedules.as_ref().expect("schedules propagated");
    assert!(sched1.enabled);
    assert!(sched1.launchd);
    assert!(sched1.crontab);
    assert_eq!(daemon.ctx.config.telemetry, snap1.telemetry);
    assert_eq!(daemon.ctx.config.schedules, snap1.schedules);
    let infos1 = capture1.messages_at(Level::INFO);
    assert!(
        infos1
            .iter()
            .any(|m| m.contains("telemetry settings updated")),
        "expected telemetry info log: {infos1:?}"
    );
    assert!(
        infos1
            .iter()
            .any(|m| m.contains("schedules settings updated")),
        "expected schedules info log: {infos1:?}"
    );

    // 2. Updating only [telemetry] preserves [schedules] and only logs telemetry update.
    std::fs::write(
        home.config_path(),
        r#"
server = "http://127.0.0.1:1"
device = "test-mac"

[telemetry]
enabled = true
interval_secs = 90
tailscale = false
launchd_services = ["com.example.svc"]

[schedules]
enabled = true
launchd = true
crontab = true
"#,
    )
    .unwrap();
    let (capture2, sub2) = LogCapture::new();
    tracing::subscriber::with_default(sub2, || {
        daemon.reload_config();
    });

    let snap2 = rx.borrow().clone();
    let tel2 = snap2.telemetry.as_ref().expect("telemetry still present");
    assert_eq!(tel2.interval_secs, 90);
    assert!(!tel2.tailscale);
    assert_eq!(snap2.schedules, snap1.schedules);
    let infos2 = capture2.messages_at(Level::INFO);
    assert!(
        infos2
            .iter()
            .any(|m| m.contains("telemetry settings updated")),
        "expected telemetry info log: {infos2:?}"
    );
    assert!(
        !infos2
            .iter()
            .any(|m| m.contains("schedules settings updated")),
        "did not expect schedules info log when unchanged: {infos2:?}"
    );

    // 3. Removing [telemetry] and [schedules] clears both sections on config_tx.
    std::fs::write(
        home.config_path(),
        r#"
server = "http://127.0.0.1:1"
device = "test-mac"
"#,
    )
    .unwrap();
    let (capture3, sub3) = LogCapture::new();
    tracing::subscriber::with_default(sub3, || {
        daemon.reload_config();
    });

    let snap3 = rx.borrow().clone();
    assert!(snap3.telemetry.is_none());
    assert!(snap3.schedules.is_none());
    assert!(daemon.ctx.config.telemetry.is_none());
    assert!(daemon.ctx.config.schedules.is_none());
    let infos3 = capture3.messages_at(Level::INFO);
    assert!(
        infos3
            .iter()
            .any(|m| m.contains("telemetry settings updated")),
        "expected telemetry clear info log: {infos3:?}"
    );
    assert!(
        infos3
            .iter()
            .any(|m| m.contains("schedules settings updated")),
        "expected schedules clear info log: {infos3:?}"
    );
}

#[tokio::test]
async fn daemon_memory_gate_startup_reservation_hysteresis_trail_and_deterministic_exemption() {
    use crate::daemon::memory_gate::{MemoryGatePlatform, MemoryProbe, OsMemoryReading};
    use std::sync::Mutex;

    struct FakeMemoryProbe(Mutex<Option<OsMemoryReading>>);

    impl FakeMemoryProbe {
        fn set(&self, reading: OsMemoryReading) {
            *self.0.lock().unwrap() = Some(reading);
        }
    }

    impl MemoryProbe for FakeMemoryProbe {
        fn probe(
            &self,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<OsMemoryReading>> + Send + '_>>
        {
            let val = self.0.lock().unwrap().clone();
            Box::pin(async move { val })
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let home = Home::at(tmp.path().join("home"));
    let config = Config {
        server: Some("http://127.0.0.1:1".to_owned()),
        device: Some("laptop-air".parse().unwrap()),
        weight_units: Some(8),
        reserve_runs: Some(0),
        ..Config::default()
    };
    let client = Client::new(
        config.server.as_deref().unwrap(),
        "test-token".to_owned(),
        None,
        None,
    )
    .unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config,
        device: "laptop-air".parse().unwrap(),
        repo: crate::identity::RepoInfo::default(),
        known: None,
        client,
    };
    let now: Timestamp = "2026-12-31T16:00:00Z".parse().unwrap();
    let probe = Arc::new(FakeMemoryProbe(Mutex::new(Some(OsMemoryReading {
        platform: MemoryGatePlatform::MacOs,
        total_gib: Some(16.0),
        avail_gib: Some(7.5),
        free_pct: Some(55.0),
        pressure_level: Some(1),
        swap_used_gib: Some(0.2),
        psi_some_avg10: None,
        psi_full_avg10: None,
    }))));

    let mut daemon = Daemon::new(ctx, T3Cli::locate(None))
        .with_clock(Arc::new(move || now))
        .with_memory_probe(probe.clone());

    // 1. Healthy probe + recent managed run (2 units started 20s ago -> 2.0 GiB startup reserve):
    //    floor=2.5 GiB, avail=7.5 GiB, reserved=2.0 GiB => mem_free = floor((7.5 - 2.5 - 2.0)/1.0) = 3.
    //    compute_free = 8 - 2 = 6 -> effective_free = min(6, 3) = 3!
    let run_id: RunId = "run-000000000000000000000091".parse().unwrap();
    daemon.state.managed_runs.insert(
        run_id.clone(),
        ManagedRun {
            run_id: run_id.clone(),
            board: "app".parse().unwrap(),
            kind: RunKind::Worker,
            task_id: None,
            tasks: Vec::new(),
            runner: "acp".to_owned(),
            native_id: None,
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "worker".to_owned(),
            started_at: now - TimeDelta::seconds(20),
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );
    daemon.sync_resource_ledger(now);
    assert!(!daemon.refresh_memory_gate(now).await);
    let hb = daemon.build_heartbeat_at(now);
    assert_eq!(hb.free_units, Some(3));
    let mem = hb
        .memory
        .as_ref()
        .expect("heartbeat includes memory snapshot");
    assert_eq!(mem.avail_gib, Some(7.5));
    assert_eq!(mem.startup_reserved_gib, Some(2.0));
    assert!(!mem.gate_tripped);
    assert!(daemon.memory_limits_units(4, now));
    assert!(!daemon.memory_limits_units(3, now));
    let (_, cap_load) = daemon.weighted_load_at(4, now);
    assert!(
        cap_load.contains("capped by memory_gate")
            && cap_load.contains("effective_free=3, mem_free_cap=3")
            && cap_load.contains("avail=7.50GiB")
            && cap_load.contains("startup_reserved=2.00GiB"),
        "expected mem_free_cap details in weighted_load: {cap_load}"
    );

    // After 95s (> 90s startup window), startup reservation expires -> mem_free = floor((7.5-2.5)/1.0) = 5.
    let later = now + TimeDelta::seconds(75);
    let hb_after_window = daemon.build_heartbeat_at(later);
    assert_eq!(hb_after_window.free_units, Some(5));
    assert_eq!(
        hb_after_window
            .memory
            .as_ref()
            .unwrap()
            .startup_reserved_gib,
        Some(0.0)
    );

    // 2. Pressure spikes -> gate trips, clamps effective_free=0, sets gate_tripped=true,
    //    and writes a durable Trail Rule record in daemon-drops.jsonl.
    probe.set(OsMemoryReading {
        platform: MemoryGatePlatform::MacOs,
        total_gib: Some(16.0),
        avail_gib: Some(2.1),
        free_pct: Some(17.0),
        pressure_level: Some(2),
        swap_used_gib: Some(1.4),
        psi_some_avg10: None,
        psi_full_avg10: None,
    });
    assert!(daemon.refresh_memory_gate(later).await);
    assert!(daemon.memory_gate_tripped());
    assert!(daemon.weighted_full(1));
    assert!(!daemon.weighted_full(0));
    assert!(daemon.memory_limits_units(2, later));
    let (_, tripped_load) = daemon.weighted_load_at(2, later);
    assert!(
        tripped_load.contains("memory_gate tripped")
            && tripped_load.contains("effective_free=0, mem_free_cap=0")
            && tripped_load.contains("avail=2.10GiB")
            && tripped_load.contains("free_pct=17.0%")
            && tripped_load.contains("pressure_level=2"),
        "expected tripped memory_gate details in weighted_load: {tripped_load}"
    );
    let hb_tripped = daemon.build_heartbeat_at(later);
    assert_eq!(hb_tripped.free_units, Some(0));
    assert!(hb_tripped.memory.as_ref().unwrap().gate_tripped);

    // 3. Clear thresholds met at later+10s, still tripped at later+39s (29s dwell),
    //    clears at later+40s (30s dwell) with a second Trail Rule record.
    probe.set(OsMemoryReading {
        platform: MemoryGatePlatform::MacOs,
        total_gib: Some(16.0),
        avail_gib: Some(6.0),
        free_pct: Some(50.0),
        pressure_level: Some(1),
        swap_used_gib: Some(0.4),
        psi_some_avg10: None,
        psi_full_avg10: None,
    });
    assert!(
        !daemon
            .refresh_memory_gate(later + TimeDelta::seconds(10))
            .await
    );
    assert!(daemon.memory_gate_tripped());
    assert!(
        !daemon
            .refresh_memory_gate(later + TimeDelta::seconds(39))
            .await
    );
    assert!(daemon.memory_gate_tripped());
    assert!(
        daemon
            .refresh_memory_gate(later + TimeDelta::seconds(40))
            .await
    );
    assert!(!daemon.memory_gate_tripped());
    let hb_cleared = daemon.build_heartbeat_at(later + TimeDelta::seconds(40));
    assert_eq!(hb_cleared.free_units, Some(3)); // floor((6.0 - 2.5)/1.0) = 3 < compute_free=6
    assert!(!hb_cleared.memory.as_ref().unwrap().gate_tripped);

    // Verify durable Trail Rule records in `$BOARD_HOME/state/daemon-drops.jsonl`.
    let drops_raw = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap();
    let records: Vec<serde_json::Value> = drops_raw
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let tripped = records
        .iter()
        .find(|r| r["kind"] == "memory_gate_tripped")
        .expect("memory_gate_tripped Trail Rule record");
    assert_eq!(tripped["subject"]["pressure_level"], 2);
    assert_eq!(tripped["subject"]["avail_gib"], 2.1);
    assert_eq!(tripped["subject"]["free_pct"], 17.0);
    assert!(tripped["subject"]["thresholds"]["trip_avail_gib"] == 2.5);

    let cleared = records
        .iter()
        .find(|r| r["kind"] == "memory_gate_cleared")
        .expect("memory_gate_cleared Trail Rule record");
    assert_eq!(cleared["subject"]["dwell_secs"], 30);
    assert_eq!(cleared["subject"]["avail_gib"], 6.0);
    assert_eq!(cleared["subject"]["free_pct"], 50.0);
}
