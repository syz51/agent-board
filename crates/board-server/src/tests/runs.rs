//! Unified runs, state machine transitions, atomic `conflict_locks`, injectable-clock
//! lease-expiry orphan sweeper, cross-device dispatcher-agnostic judge/merger rights, and
//! standing `review: pass` verification (`docs/SCHEDULER_DESIGN.md`, Section 3.3).

use chrono::TimeDelta;
use serde_json::{Value, json};

use super::{REPO, T, check};

const WORKER: &str = "t3:worker";
const REVIEWER: &str = "t3:reviewer";
const MERGER: &str = "t3:merger";
const OUTSIDER: &str = "t3:outsider";
const DISPATCH_MAC: &str = "dispatch:mac";
const DISPATCH_LINUX: &str = "dispatch:linux-runner";

async fn create_device(t: &T, name: &str) -> String {
    let (s, v) = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": name })))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    v["token"].as_str().unwrap().to_owned()
}

async fn send_as_device(
    t: &T,
    token: &str,
    method: &str,
    path: &str,
    agent: Option<&str>,
    body: Option<Value>,
) -> (u16, Value) {
    let bearer = format!("Bearer {token}");
    let mut headers = vec![("authorization", bearer.as_str())];
    if let Some(a) = agent {
        headers.push(("x-board-agent", a));
    }
    let (s, v) = t.send(method, path, &headers, body).await;
    (s.as_u16(), v)
}

#[tokio::test]
async fn runs_crud_auth_filtering_and_open_enum_validation() {
    let t = T::new();
    let linux_token = create_device(&t, "linux-runner").await;
    t.board("factory", &[REPO]).await;
    t.board("other", &[]).await;
    t.register(WORKER, Some(REPO), Some("main")).await;
    let worker_handle = t
        .ok("GET", &format!("/v1/agents/{WORKER}"), None, None)
        .await["handle"]
        .as_str()
        .unwrap()
        .to_owned();
    let task_id = t.task(WORKER, "factory", "Implement unified runs").await;

    // Device token (`mac`) cannot create a run for another device (`linux-runner`).
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "kind": "worker",
                "device": "linux-runner",
                "runner": "acp",
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // Mismatched task_id and board -> 400 invalid.
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_id,
                "board": "other",
                "kind": "worker",
                "device": "mac",
                "runner": "acp",
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");

    // Unknown open enums are refused with 400 invalid on create, filter, and patch.
    for bad in [
        json!({ "kind": "quantum", "device": "mac", "runner": "acp" }),
        json!({ "kind": "worker", "origin": "cron", "device": "mac", "runner": "acp" }),
        json!({ "kind": "worker", "state": "teleporting", "device": "mac", "runner": "acp" }),
        json!({ "kind": "worker", "state": "succeeded", "device": "mac", "runner": "acp" }),
        json!({ "kind": "worker", "state": "queued", "device": "mac", "runner": "acp", "lease_ttl_secs": 60 }),
    ] {
        let (code, err, v) = t.fail("POST", "/v1/runs", None, Some(bad)).await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");
    }
    for query in [
        "/v1/runs?kind=quantum",
        "/v1/runs?origin=cron",
        "/v1/runs?state=teleporting",
    ] {
        let (code, err, v) = t.fail("GET", query, None, None).await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{query}: {v}");
    }

    // An ordinary worker agent cannot create a managed run (prevents self-escalation to
    // managed judge/merger rights), while an interactive run is allowed.
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/runs",
            Some(WORKER),
            Some(json!({
                "task_id": task_id,
                "kind": "merge",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "agent_id": WORKER,
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // Create a managed worker run on `mac` as `dispatch:mac` (board derived automatically
    // from task_id, agent_id resolved from short handle, policy_version trimmed, default 3m lease).
    let run1 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "task_id": task_id,
                "kind": "worker",
                "device": "mac",
                "runner": "acp",
                "agent_id": worker_handle,
                "worktree_branch": "task/factory-1",
                "cwd": "/tmp/wt",
                "title": "Worker run 1",
                "cost_units": 2,
                "policy_version": " v1\n"
            })),
        )
        .await;
    let run1_id = run1["id"].as_str().unwrap().to_owned();
    assert!(run1_id.starts_with("run-"), "{run1_id}");
    assert_eq!(run1["board"], "factory");
    assert_eq!(run1["task_id"], task_id);
    assert_eq!(run1["origin"], "managed");
    assert_eq!(run1["state"], "leased");
    assert_eq!(run1["agent_id"], WORKER);
    assert_eq!(run1["cost_units"], 2);
    assert_eq!(run1["policy_version"], "v1");
    assert!(run1["lease_expires_at"].is_string());
    assert!(run1.get("started_at").is_none());

    // An ordinary worker agent cannot PATCH a managed run even on the same device.
    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            Some(WORKER),
            Some(json!({ "state": "starting" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // Advance clock 1s and create a second interactive run on `linux-runner` via user token.
    t.advance(TimeDelta::seconds(1));
    let (s, run2) = t
        .as_user(
            "POST",
            "/v1/runs",
            Some(json!({
                "board": "other",
                "kind": "interactive",
                "origin": "interactive",
                "device": "linux-runner",
                "runner": "tmux",
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{run2}");
    let run2_id = run2["id"].as_str().unwrap().to_owned();
    assert_eq!(run2["state"], "running");
    assert!(run2.get("lease_expires_at").is_none());
    assert!(run2["started_at"].is_string());

    // GET /v1/runs/{id}
    let fetched = t
        .ok("GET", &format!("/v1/runs/{run1_id}"), None, None)
        .await;
    assert_eq!(fetched, run1);

    // GET /v1/runs lists newest first and supports all query filters.
    let all = t.ok("GET", "/v1/runs", None, None).await;
    let ids: Vec<&str> = all
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [run2_id.as_str(), run1_id.as_str()]);

    let by_board = t.ok("GET", "/v1/runs?board=factory", None, None).await;
    assert_eq!(by_board.as_array().unwrap().len(), 1);
    assert_eq!(by_board[0]["id"], run1_id);

    let by_task = t
        .ok("GET", &format!("/v1/runs?task={task_id}"), None, None)
        .await;
    assert_eq!(by_task.as_array().unwrap().len(), 1);
    assert_eq!(by_task[0]["id"], run1_id);

    let by_device = t
        .ok("GET", "/v1/runs?device=linux-runner", None, None)
        .await;
    assert_eq!(by_device.as_array().unwrap().len(), 1);
    assert_eq!(by_device[0]["id"], run2_id);

    let by_handle = t
        .ok(
            "GET",
            &format!("/v1/runs?agent={worker_handle}"),
            None,
            None,
        )
        .await;
    assert_eq!(by_handle.as_array().unwrap().len(), 1);
    assert_eq!(by_handle[0]["id"], run1_id);

    let by_origin = t
        .ok("GET", "/v1/runs?origin=interactive&active=true", None, None)
        .await;
    assert_eq!(by_origin.as_array().unwrap().len(), 1);
    assert_eq!(by_origin[0]["id"], run2_id);

    let limited = t.ok("GET", "/v1/runs?limit=1", None, None).await;
    assert_eq!(limited.as_array().unwrap().len(), 1);
    assert_eq!(limited[0]["id"], run2_id);

    // Device `linux-runner` cannot PATCH `mac`'s run (403 forbidden).
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/runs/{run1_id}"),
        None,
        Some(json!({ "state": "starting" })),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    // Unknown state on PATCH -> 400 invalid.
    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "future_state" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");
}

#[tokio::test]
async fn run_state_machine_transitions_archival_and_rollback_safety() {
    let t = T::new();
    t.board("factory", &[REPO]).await;

    // Queued -> cannot jump directly to running; can go queued -> leased -> starting ->
    // running <-> waiting_external -> succeeded.
    let q = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "factory",
                "kind": "command",
                "device": "mac",
                "runner": "deterministic",
                "state": "queued"
            })),
        )
        .await;
    let id = q["id"].as_str().unwrap().to_owned();
    assert_eq!(q["state"], "queued");
    assert!(q.get("lease_expires_at").is_none());

    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid_transition"), "{v}");

    // queued -> leased grants default 3m lease.
    let leased = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "leased" })),
        )
        .await;
    assert_eq!(leased["state"], "leased");
    assert!(leased["lease_expires_at"].is_string());

    // leased -> succeeded is forbidden.
    let (code, err, _) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid_transition"));

    // leased -> starting -> running -> waiting_external -> running -> succeeded.
    let starting = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "starting" })),
        )
        .await;
    assert_eq!(starting["state"], "starting");
    assert!(starting.get("started_at").is_none());

    // starting -> succeeded is forbidden.
    let (code, err, _) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid_transition"));

    let running = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await;
    assert_eq!(running["state"], "running");
    assert!(running["started_at"].is_string());

    let waiting = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "waiting_external" })),
        )
        .await;
    assert_eq!(waiting["state"], "waiting_external");

    let resumed = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await;
    assert_eq!(resumed["state"], "running");

    // Pure lease renewal does not spam the event log.
    let seq_before = t.count("SELECT MAX(seq) FROM events");
    t.advance(TimeDelta::seconds(30));
    let renewed = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "lease_ttl_secs": 240 })),
        )
        .await;
    assert_ne!(renewed["lease_expires_at"], resumed["lease_expires_at"]);
    assert_eq!(t.count("SELECT MAX(seq) FROM events"), seq_before);

    let done = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({
                "state": "succeeded",
                "outcome": { "exit_code": 0 }
            })),
        )
        .await;
    assert_eq!(done["state"], "succeeded");
    assert!(done["ended_at"].is_string());
    assert!(done.get("lease_expires_at").is_none());
    assert_eq!(done["outcome"], json!({ "exit_code": 0 }));

    // active=true excludes terminal runs; active=false includes them.
    assert!(
        t.ok("GET", "/v1/runs?active=true", None, None)
            .await
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        t.ok("GET", "/v1/runs?active=false", None, None)
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // Terminal run cannot transition or renew lease.
    for bad in [
        json!({ "state": "running" }),
        json!({ "state": "failed" }),
        json!({ "state": "succeeded" }),
        json!({ "lease_ttl_secs": 120 }),
    ] {
        let (code, err, v) = t
            .fail("PATCH", &format!("/v1/runs/{id}"), None, Some(bad))
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid_transition"), "{v}");
    }

    // Post-terminal transcript archival upload succeeds without altering terminal state
    // and stores trimmed token values.
    let archived = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({
                "transcript_uri": "s3://archive-bucket/runs/factory/run-1.tar.zst",
                "transcript_sha256": "\tdeadbeef0123456789\r\n"
            })),
        )
        .await;
    assert_eq!(archived["state"], "succeeded");
    assert_eq!(
        archived["transcript_uri"],
        "s3://archive-bucket/runs/factory/run-1.tar.zst"
    );
    assert_eq!(archived["transcript_sha256"], "deadbeef0123456789");

    // Rollback safety: an unknown future state stored in SQLite is preserved on partial
    // metadata PATCH and refused on state transition, lease renewal, or lock acquisition.
    t.exec(&format!(
        "UPDATE runs SET state = 'draining_future' WHERE id = '{id}'"
    ));
    for bad in [
        json!({ "state": "cancelled" }),
        json!({ "lease_ttl_secs": 120 }),
        json!({ "conflict_keys": [{ "key": "repo:example/app:write", "max": 1 }] }),
    ] {
        let (code, err, v) = t
            .fail("PATCH", &format!("/v1/runs/{id}"), None, Some(bad))
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid_transition"), "{v}");
    }
    assert_eq!(t.count("SELECT COUNT(*) FROM conflict_locks"), 0);
    let patched = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "title": "Updated title" })),
        )
        .await;
    assert_eq!(patched["state"], "unknown");
    assert_eq!(
        t.strings(&format!("SELECT state FROM runs WHERE id = '{id}'")),
        ["draining_future"]
    );
}

#[tokio::test]
async fn conflict_locks_enforce_atomic_contention_and_release_on_terminal_state() {
    let t = T::new();
    let linux_token = create_device(&t, "linux-runner").await;
    t.board("factory", &[REPO]).await;

    let merge_key = format!("repo:{REPO}:merge");
    let write_key = format!("repo:{REPO}:write");

    // Run 1 acquires exclusive merge lock (max=1) and shared write lock (max=2).
    let run1 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "factory",
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "conflict_keys": [
                    { "key": merge_key, "max": 1 },
                    { "key": write_key, "max": 2 }
                ]
            })),
        )
        .await;
    let run1_id = run1["id"].as_str().unwrap().to_owned();
    assert_eq!(run1["conflict_locks"].as_array().unwrap().len(), 2);

    // Run 2 on another device (acting as dispatch:linux-runner) requests both `write_key`
    // (available) AND `merge_key` (at capacity 1/1): entire request rolls back atomically
    // with 409 claim_refused, and expected lock contention is never recorded in api_errors!
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "POST",
        "/v1/runs",
        Some(DISPATCH_LINUX),
        Some(json!({
            "board": "factory",
            "kind": "merge",
            "device": "linux-runner",
            "runner": "deterministic",
            "conflict_keys": [
                { "key": write_key, "max": 2 },
                { "key": merge_key, "max": 1 }
            ]
        })),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    assert!(v["message"].as_str().unwrap().contains(&merge_key), "{v}");
    assert!(v["next"].as_str().unwrap().contains(&run1_id), "{v}");
    assert_eq!(t.count("SELECT COUNT(*) FROM runs"), 1, "rolled back");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM conflict_locks"),
        2,
        "no leaked locks from refused run"
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM api_errors"),
        0,
        "expected conflict lock 409 must not record as signal friction"
    );

    // Run 2 requesting only `write_key` (max=2) succeeds (now 2/2).
    let (s, run2) = send_as_device(
        &t,
        &linux_token,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "factory",
            "kind": "worker",
            "device": "linux-runner",
            "runner": "acp",
            "conflict_keys": [{ "key": write_key, "max": 2 }]
        })),
    )
    .await;
    assert_eq!(s, 200, "{run2}");
    let run2_id = run2["id"].as_str().unwrap().to_owned();

    // Run 3 requesting `write_key` is refused (2/2 full).
    let (code, err, _) = t
        .fail(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "factory",
                "kind": "worker",
                "device": "mac",
                "runner": "acp",
                "conflict_keys": [{ "key": write_key, "max": 2 }]
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"));

    // Cancelling Run 1 atomically releases both its locks and emits `run_cancelled`.
    let cancelled = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "cancelled", "reason": "operator cancelled" })),
        )
        .await;
    assert_eq!(cancelled["state"], "cancelled");
    assert!(cancelled.get("conflict_locks").is_none());

    let events = t
        .ok("GET", "/v1/events?board=factory&since=0", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let cancel_ev = events
        .iter()
        .find(|e| e["type"] == "run_cancelled")
        .expect("run_cancelled event emitted");
    assert_eq!(cancel_ev["payload"]["run_id"], run1_id);
    assert_eq!(cancel_ev["payload"]["reason"], "operator cancelled");
    assert_eq!(
        cancel_ev["payload"]["released_locks"],
        json!([merge_key, write_key])
    );

    // Now a new merge run on `linux-runner` can acquire `merge_key`!
    let (s, run3) = send_as_device(
        &t,
        &linux_token,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "factory",
            "kind": "merge",
            "device": "linux-runner",
            "runner": "deterministic",
            "conflict_keys": [{ "key": merge_key, "max": 1 }]
        })),
    )
    .await;
    assert_eq!(s, 200, "{run3}");
    assert_ne!(run3["id"], run2_id);
}

#[tokio::test]
async fn sweeper_orphans_expired_managed_runs_releases_locks_and_writes_trail_rule_event() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.register(WORKER, Some(REPO), Some("task/factory-1")).await;
    let task_id = t.task(WORKER, "factory", "Long running build").await;

    let lock_key = format!("repo:{REPO}:write");
    let run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "task_id": task_id,
                "kind": "worker",
                "device": "mac",
                "runner": "acp",
                "agent_id": WORKER,
                "state": "running",
                "worktree_branch": "task/factory-1",
                "conflict_keys": [{ "key": lock_key, "max": 1 }]
            })),
        )
        .await;
    let run_id = run["id"].as_str().unwrap().to_owned();
    let expected_expiry = run["lease_expires_at"].clone();

    // Also create a queued run and an interactive run: neither should be swept.
    let queued = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "factory",
                "kind": "command",
                "device": "mac",
                "runner": "deterministic",
                "state": "queued"
            })),
        )
        .await;
    let interactive = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "factory",
                "kind": "interactive",
                "origin": "interactive",
                "device": "mac",
                "runner": "t3"
            })),
        )
        .await;

    // At +179s (1s before 3m TTL): nothing swept.
    t.advance(TimeDelta::seconds(179));
    assert_eq!(t.sweep_runs(), 0);
    assert_eq!(
        t.ok("GET", &format!("/v1/runs/{run_id}"), None, None).await["state"],
        "running"
    );

    // At +181s (1s past expiry): managed run transitions atomically to `orphaned`,
    // releases its conflict lock, and writes a Trail Rule `run_orphaned` event.
    t.advance(TimeDelta::seconds(2));
    assert_eq!(t.sweep_runs(), 1);

    let after = t.ok("GET", &format!("/v1/runs/{run_id}"), None, None).await;
    assert_eq!(after["state"], "orphaned");
    assert_eq!(after["reason"], "lease expired on mac");
    assert!(after["ended_at"].is_string());
    assert!(after.get("lease_expires_at").is_none());
    assert!(after.get("conflict_locks").is_none());
    assert_eq!(t.count("SELECT COUNT(*) FROM conflict_locks"), 0);

    // Queued and interactive runs stay untouched.
    assert_eq!(
        t.ok(
            "GET",
            &format!("/v1/runs/{}", queued["id"].as_str().unwrap()),
            None,
            None
        )
        .await["state"],
        "queued"
    );
    assert_eq!(
        t.ok(
            "GET",
            &format!("/v1/runs/{}", interactive["id"].as_str().unwrap()),
            None,
            None
        )
        .await["state"],
        "running"
    );

    // Verify Trail Rule `run_orphaned` event carries device, branch, task, cause, expiry,
    // and released locks.
    let events = t
        .ok("GET", "/v1/events?board=factory&since=0", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let orphan = events
        .iter()
        .find(|e| e["type"] == "run_orphaned")
        .expect("run_orphaned Trail Rule event");
    assert_eq!(orphan["actor"], "server");
    assert_eq!(orphan["task"], task_id);
    assert_eq!(orphan["payload"]["run_id"], run_id);
    assert_eq!(orphan["payload"]["device"], "mac");
    assert_eq!(orphan["payload"]["worktree_branch"], "task/factory-1");
    assert_eq!(orphan["payload"]["cause"], "lease_expired");
    assert_eq!(orphan["payload"]["lease_expires_at"], expected_expiry);
    assert_eq!(orphan["payload"]["expired_by_ms"], 1000);
    assert_eq!(orphan["payload"]["released_locks"], json!([lock_key]));

    // Sweeping again is idempotent (0 swept).
    assert_eq!(t.sweep_runs(), 0);
}

#[tokio::test]
async fn live_judge_and_merger_runs_grant_coordinator_rights_across_devices_without_board_lease() {
    let t = T::new();
    let linux_token = create_device(&t, "linux-runner").await;
    t.board("factory", &[REPO]).await;
    t.board("other", &[]).await;

    // Register worker on `mac`, reviewer & merger on `linux-runner`. No board holds any
    // coordinator lease!
    t.register(WORKER, Some(REPO), None).await;
    for agent in [REVIEWER, MERGER, OUTSIDER] {
        let (s, v) = send_as_device(
            &t,
            &linux_token,
            "POST",
            "/v1/agents",
            Some(agent),
            Some(json!({ "id": agent, "runtime": "claude", "device": "linux-runner" })),
        )
        .await;
        assert_eq!(s, 200, "{v}");
    }

    let task_id = t.task(WORKER, "factory", "Cross-device work").await;
    let other_task = t.task(WORKER, "other", "Other board work").await;
    assert_eq!(t.claim(WORKER, &task_id).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    assert_eq!(t.claim(WORKER, &other_task).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &other_task, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    // Without a Run or coordinator lease, MERGER and REVIEWER cannot hand over `task_id`.
    let version = t.get_task(&task_id).await["version"].clone();
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/tasks/{task_id}"),
        Some(MERGER),
        Some(json!({ "agent": MERGER, "version": version, "owner": MERGER })),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    // A `worker` run does NOT grant coordinator rights.
    let (s, worker_run) = send_as_device(
        &t,
        &linux_token,
        "POST",
        "/v1/runs",
        Some(DISPATCH_LINUX),
        Some(json!({
            "board": "factory",
            "kind": "worker",
            "device": "linux-runner",
            "runner": "acp",
            "agent_id": OUTSIDER,
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{worker_run}");
    let version = t.get_task(&task_id).await["version"].clone();
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/tasks/{task_id}"),
        Some(OUTSIDER),
        Some(json!({ "agent": OUTSIDER, "version": version, "owner": OUTSIDER })),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    // Start a live `review` Run on `linux-runner` for `factory` (still NO coordinator lease).
    let (s, review_run) = send_as_device(
        &t,
        &linux_token,
        "POST",
        "/v1/runs",
        Some(DISPATCH_LINUX),
        Some(json!({
            "task_id": task_id,
            "kind": "review",
            "device": "linux-runner",
            "runner": "acp",
            "agent_id": REVIEWER,
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{review_run}");
    let review_run_id = review_run["id"].as_str().unwrap().to_owned();

    // REVIEWER now has coordinator rights on `factory` (can move task to blocked, then back
    // to review, and its `said` is kept), but NOT on `other`.
    let version = t.get_task(&task_id).await["version"].clone();
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/tasks/{task_id}"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "version": version,
            "status": "blocked",
            "blocked_reason": "needs rebase"
        })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let version = v["version"].clone();
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/tasks/{task_id}"),
        Some(REVIEWER),
        Some(json!({ "agent": REVIEWER, "version": version, "status": "review" })),
    )
    .await;
    assert_eq!(s, 200, "{v}");

    // Rights do not leak to `other`.
    let other_ver = t.get_task(&other_task).await["version"].clone();
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/tasks/{other_task}"),
        Some(REVIEWER),
        Some(json!({ "agent": REVIEWER, "version": other_ver, "owner": REVIEWER })),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    // Turn ending (`said`) is recorded for a live judge run.
    let (s, _) = send_as_device(
        &t,
        &linux_token,
        "POST",
        &format!("/v1/agents/{REVIEWER}/state"),
        Some(REVIEWER),
        Some(json!({ "state": "idle", "paused_until": null, "said": "review done" })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, said) = t
        .as_user("GET", &format!("/v1/agents/{REVIEWER}/said"), None)
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(said[0]["board"], "factory");
    assert_eq!(said[0]["text"], "review done");

    // Once the review run ends (`succeeded`), REVIEWER immediately loses coordinator rights.
    let (s, _) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/runs/{review_run_id}"),
        Some(DISPATCH_LINUX),
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(s, 200);
    let version = t.get_task(&task_id).await["version"].clone();
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/tasks/{task_id}"),
        Some(REVIEWER),
        Some(json!({ "agent": REVIEWER, "version": version, "owner": REVIEWER })),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    // Start a live `merge` Run on `linux-runner`: MERGER hands `task_id` to itself and
    // marks it done without any coordinator lease!
    let (s, merge_run) = send_as_device(
        &t,
        &linux_token,
        "POST",
        "/v1/runs",
        Some(DISPATCH_LINUX),
        Some(json!({
            "task_id": task_id,
            "kind": "merge",
            "device": "linux-runner",
            "runner": "deterministic",
            "agent_id": MERGER,
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{merge_run}");

    let version = t.get_task(&task_id).await["version"].clone();
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/tasks/{task_id}"),
        Some(MERGER),
        Some(json!({ "agent": MERGER, "version": version, "owner": MERGER })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let version = v["version"].clone();
    let (s, done) = send_as_device(
        &t,
        &linux_token,
        "POST",
        &format!("/v1/tasks/{task_id}/done"),
        Some(MERGER),
        Some(json!({ "agent": MERGER, "version": version, "evidence": check(0) })),
    )
    .await;
    assert_eq!(s, 200, "{done}");
    assert_eq!(done["status"], "done");

    // Once the merge run's lease expires (even before the sweeper runs), rights lapse.
    let task2 = t.task(WORKER, "factory", "Second cross-device task").await;
    assert_eq!(t.claim(WORKER, &task2).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &task2, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    t.advance(TimeDelta::seconds(181));
    let version = t.get_task(&task2).await["version"].clone();
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/tasks/{task2}"),
        Some(MERGER),
        Some(json!({ "agent": MERGER, "version": version, "owner": MERGER })),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
}

#[tokio::test]
async fn standing_review_pass_verifies_registered_review_run_across_devices_and_rejects_fail() {
    let t = T::new();
    let linux_token = create_device(&t, "linux-runner").await;
    t.board("factory", &[REPO]).await;
    t.register(WORKER, Some(REPO), None).await;
    for agent in [REVIEWER, OUTSIDER, DISPATCH_LINUX] {
        let (s, v) = send_as_device(
            &t,
            &linux_token,
            "POST",
            "/v1/agents",
            Some(agent),
            Some(json!({ "id": agent, "runtime": "claude", "device": "linux-runner" })),
        )
        .await;
        assert_eq!(s, 200, "{v}");
    }

    let task_id = t.task(WORKER, "factory", "Verify standing review").await;
    assert_eq!(t.claim(WORKER, &task_id).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    // No review note yet -> no standing pass.
    assert_eq!(t.standing_review_pass(&task_id), None);

    // Self-review by task owner does NOT count.
    t.ok(
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "decision", "text": "review: pass. LGTM" })),
    )
    .await;
    assert_eq!(t.standing_review_pass(&task_id), None);

    // Unregistered outsider writing `review: pass` does NOT count.
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(OUTSIDER),
        Some(
            json!({ "agent": OUTSIDER, "kind": "decision", "text": "review: pass. Unauthorized" }),
        ),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(t.standing_review_pass(&task_id), None);

    // Register a `review` Run on `linux-runner` (different device from `mac` worker).
    let (s, review_run) = send_as_device(
        &t,
        &linux_token,
        "POST",
        "/v1/runs",
        Some(DISPATCH_LINUX),
        Some(json!({
            "task_id": task_id,
            "kind": "review",
            "device": "linux-runner",
            "runner": "acp",
            "agent_id": REVIEWER,
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{review_run}");
    let review_run_id = review_run["id"].as_str().unwrap().to_owned();

    // Clean `review: fail` with Run transitioning to `succeeded` MUST NOT count as pass!
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "review: fail: missing edge-case test"
        })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let (s, _) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/runs/{review_run_id}"),
        Some(DISPATCH_LINUX),
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(
        t.standing_review_pass(&task_id),
        None,
        "clean review: fail with state=succeeded must never count as standing pass"
    );

    // Worker fixes and re-parks in `review`; second review run posts `review: pass`.
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "doing" }))
            .await
            .0,
        200
    );
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    let (s, pass_note) = send_as_device(
        &t,
        &linux_token,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "review: pass. All checks verified.\npr: none"
        })),
    )
    .await;
    assert_eq!(s, 200, "{pass_note}");
    let standing = t
        .standing_review_pass(&task_id)
        .expect("registered review Run pass stands across devices");
    assert_eq!(standing.agent.as_str(), REVIEWER);
    assert_eq!(standing.id, pass_note["id"].as_i64().unwrap());

    // Moving the task out of `review` and back into `review` invalidates the older pass!
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "doing" }))
            .await
            .0,
        200
    );
    assert_eq!(t.standing_review_pass(&task_id), None);
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    assert_eq!(
        t.standing_review_pass(&task_id),
        None,
        "older review: pass before latest move to review must not stand"
    );

    // New `review: pass` stands; non-dispatcher `review: void` notes (owner, judge,
    // unrelated agent) must NOT withdraw it, while a dispatcher's `review: void` DOES.
    let (s, pass2) = send_as_device(
        &t,
        &linux_token,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(REVIEWER),
        Some(json!({ "agent": REVIEWER, "kind": "decision", "text": "decision: review: pass. Ready" })),
    )
    .await;
    assert_eq!(s, 200, "{pass2}");
    let pass2_id = pass2["id"].as_i64().unwrap();
    assert_eq!(
        t.standing_review_pass(&task_id).map(|n| n.id),
        Some(pass2_id)
    );

    // Task owner's `review: void` does not withdraw the standing pass.
    t.ok(
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "decision", "text": "review: void: owner attempt" })),
    )
    .await;
    assert_eq!(
        t.standing_review_pass(&task_id).map(|n| n.id),
        Some(pass2_id),
        "owner review: void must not withdraw standing pass"
    );

    // Registered judge's `review: void` does not withdraw the standing pass.
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(REVIEWER),
        Some(
            json!({ "agent": REVIEWER, "kind": "decision", "text": "review: void: judge attempt" }),
        ),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        t.standing_review_pass(&task_id).map(|n| n.id),
        Some(pass2_id),
        "judge review: void must not withdraw standing pass"
    );

    // Unrelated outsider's `review: void` does not withdraw the standing pass.
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(OUTSIDER),
        Some(json!({ "agent": OUTSIDER, "kind": "decision", "text": "review: void: outsider attempt" })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        t.standing_review_pass(&task_id).map(|n| n.id),
        Some(pass2_id),
        "unrelated agent review: void must not withdraw standing pass"
    );

    // Dispatcher's own `review: void` DOES withdraw the standing pass.
    let (s, v) = send_as_device(
        &t,
        &linux_token,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(DISPATCH_LINUX),
        Some(json!({ "agent": DISPATCH_LINUX, "kind": "decision", "text": "review: void: PR closed" })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(t.standing_review_pass(&task_id), None);
}

#[tokio::test]
async fn standing_review_pass_preserves_backward_compatibility_with_legacy_judges() {
    let t = T::new();
    const DISPATCH: &str = "dispatch:mac";
    const LEGACY_JUDGE: &str = "t3:legacy-judge";

    t.board("factory", &[REPO]).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    t.register(DISPATCH, None, None).await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(LEGACY_JUDGE, None, None).await;
    t.ok(
        "POST",
        "/v1/boards/factory/coordinator",
        Some(DISPATCH),
        Some(json!({ "device": "mac", "agent": DISPATCH })),
    )
    .await;

    let task_id = t.task(WORKER, "factory", "Legacy review task").await;
    assert_eq!(t.claim(WORKER, &task_id).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    // Register via legacy POST /v1/boards/{slug}/judges.
    t.ok(
        "POST",
        "/v1/boards/factory/judges",
        Some(DISPATCH),
        Some(json!({ "agent": LEGACY_JUDGE, "kind": "review", "tasks": [task_id] })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(LEGACY_JUDGE),
        Some(json!({ "agent": LEGACY_JUDGE, "kind": "decision", "text": "review: pass. Clean" })),
    )
    .await;
    assert_eq!(
        t.standing_review_pass(&task_id)
            .expect("legacy registered judge pass stands")
            .agent
            .as_str(),
        LEGACY_JUDGE
    );

    // Even after the legacy judge ends and its row in `judges` is pruned by a later judge
    // registration, the durable `board_updated` judge event keeps the standing pass valid!
    t.ok(
        "POST",
        &format!("/v1/agents/{LEGACY_JUDGE}/state"),
        Some(LEGACY_JUDGE),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/factory/judges",
        Some(DISPATCH),
        Some(json!({ "agent": "t3:other-judge", "kind": "goal" })),
    )
    .await;
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM judges WHERE agent = '{LEGACY_JUDGE}'"
        )),
        0
    );
    assert!(
        t.standing_review_pass(&task_id).is_some(),
        "standing pass survives legacy judges table cleanup"
    );
}

#[tokio::test]
async fn standing_review_pass_rejects_interactive_queued_cancelled_and_like_wildcards() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.register(DISPATCH_MAC, None, None).await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(OUTSIDER, None, None).await;
    const WILDCARD: &str = "t3:%";
    const WRONG_CASE: &str = "t3:Real-Judge";
    t.register(WILDCARD, None, None).await;
    t.register(WRONG_CASE, None, None).await;

    let task_id = t.task(WORKER, "factory", "Hardened review check").await;
    assert_eq!(t.claim(WORKER, &task_id).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    // 1. Interactive run of kind=review must NOT qualify as a managed review run.
    t.ok(
        "POST",
        "/v1/runs",
        Some(OUTSIDER),
        Some(json!({
            "task_id": task_id,
            "kind": "review",
            "origin": "interactive",
            "device": "mac",
            "runner": "t3",
            "agent_id": OUTSIDER
        })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(OUTSIDER),
        Some(json!({ "agent": OUTSIDER, "kind": "decision", "text": "review: pass. Fake" })),
    )
    .await;
    assert_eq!(t.standing_review_pass(&task_id), None);

    // 2. Managed review run cancelled directly from `queued` (never leased/started) must NOT qualify.
    let q = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "task_id": task_id,
                "kind": "review",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "agent_id": OUTSIDER,
                "state": "queued"
            })),
        )
        .await;
    t.ok(
        "PATCH",
        &format!("/v1/runs/{}", q["id"].as_str().unwrap()),
        Some(DISPATCH_MAC),
        Some(json!({ "state": "cancelled" })),
    )
    .await;
    assert_eq!(t.standing_review_pass(&task_id), None);

    // 3. Legacy dispatcher note ending in `(agent t3:real-judge)` must NOT match SQLite LIKE
    //    wildcard agent `t3:%` or case-variant `t3:Real-Judge`.
    t.ok(
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(DISPATCH_MAC),
        Some(json!({
            "agent": DISPATCH_MAC,
            "kind": "note",
            "text": "note: the dispatcher started a review judge for this task: Review (agent t3:real-judge)"
        })),
    )
    .await;
    for impostor in [WILDCARD, WRONG_CASE] {
        t.ok(
            "POST",
            &format!("/v1/tasks/{task_id}/notes"),
            Some(impostor),
            Some(json!({ "agent": impostor, "kind": "decision", "text": "review: pass. Spoofed" })),
        )
        .await;
        assert_eq!(
            t.standing_review_pass(&task_id),
            None,
            "{impostor} must not match legacy judge note"
        );
    }
}

#[tokio::test]
async fn end_unseen_skips_agent_with_live_managed_judge_run_until_expiry() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, None, None).await;

    // Create a managed review run with a 2-hour lease so it outlives `owner_left_secs` (1h).
    t.ok(
        "POST",
        "/v1/runs",
        Some(DISPATCH_MAC),
        Some(json!({
            "board": "factory",
            "kind": "review",
            "device": "mac",
            "runner": "acp",
            "agent_id": REVIEWER,
            "state": "running",
            "lease_ttl_secs": 7200
        })),
    )
    .await;

    // After 61m unseen: WORKER ends, while REVIEWER is protected by its live managed run.
    t.advance(TimeDelta::minutes(61));
    assert_eq!(t.end_unseen(), 1);
    assert_eq!(
        [WORKER, REVIEWER].map(|a| t.state_of(a)),
        ["ended", "running"]
    );

    // Once the run's 2h lease expires and is swept, `end_unseen` ends REVIEWER too.
    t.advance(TimeDelta::minutes(60));
    assert_eq!(t.sweep_runs(), 1);
    assert_eq!(t.end_unseen(), 1);
    assert_eq!(t.state_of(REVIEWER), "ended");
}

#[tokio::test]
async fn waiting_external_releases_repo_write_locks_reacquires_on_resume_and_reconciles_legacy_rows()
 {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.register(WORKER, Some(REPO), Some("task/factory-1")).await;
    let write_key = format!("repo:{REPO}:write");
    let extra_write_key = "repo:github.com/example/other:write";
    let custom_key = "db:migrate";
    let task_id = t
        .task_with(
            WORKER,
            json!({
                "board": "factory",
                "title": "Worker waiting on ask",
                "conflict_keys": [{ "key": extra_write_key, "max": 1 }]
            }),
        )
        .await;
    let task2_id = t.task(WORKER, "factory", "Peer worker task").await;

    // 1. Managed worker run holds derived `repo:<repo>:write`, an explicit cross-repo
    //    `repo:<other>:write` from `task.conflict_keys`, and a non-write custom lock.
    let run1 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "task_id": task_id,
                "kind": "worker",
                "device": "mac",
                "runner": "acp",
                "agent_id": WORKER,
                "state": "running",
                "conflict_keys": [
                    { "key": write_key, "max": 1 },
                    { "key": extra_write_key, "max": 1 },
                    { "key": custom_key, "max": 1 }
                ]
            })),
        )
        .await;
    let run1_id = run1["id"].as_str().unwrap().to_owned();
    assert_eq!(run1["conflict_locks"].as_array().unwrap().len(), 3);

    // Transitioning `running -> waiting_external` releases all `repo:*:write` locks while
    // preserving non-write locks (`db:migrate`), and records `released_locks` in the Trail Rule event.
    let waiting = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            Some(DISPATCH_MAC),
            Some(json!({ "state": "waiting_external" })),
        )
        .await;
    assert_eq!(waiting["state"], "waiting_external");
    let held_keys: Vec<&str> = waiting["conflict_locks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["key"].as_str().unwrap())
        .collect();
    assert_eq!(
        held_keys,
        vec![custom_key],
        "waiting_external must release repo:*:write while keeping non-write locks: {waiting}"
    );
    let events = t
        .ok("GET", "/v1/events?board=factory&since=0", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let wait_ev = events
        .iter()
        .find(|e| {
            e["type"] == "run_updated"
                && e["payload"]["run_id"] == run1_id
                && e["payload"]["to"] == "waiting_external"
        })
        .expect("run_updated Trail Rule event for waiting_external");
    assert_eq!(
        wait_ev["payload"]["released_locks"],
        json!([write_key, extra_write_key])
    );

    // Acquiring `repo:*:write` while in `waiting_external` is refused with 400 invalid.
    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            Some(DISPATCH_MAC),
            Some(json!({ "conflict_keys": [{ "key": write_key, "max": 1 }] })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");

    // Peer worker can now acquire `repo:<repo>:write` (max=1) while run1 is waiting_external!
    let run2 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "task_id": task2_id,
                "kind": "worker",
                "device": "mac",
                "runner": "acp",
                "state": "running",
                "conflict_keys": [{ "key": write_key, "max": 1 }]
            })),
        )
        .await;
    let run2_id = run2["id"].as_str().unwrap().to_owned();

    // Resuming run1 (`waiting_external -> running`) re-acquires `repo:<repo>:write` cleanly
    // without failing with 409 even though run2 currently occupies 1/1, so the resumed run's
    // lease renewal never fails and a 3rd worker is blocked until concurrency drops below cap.
    let resumed = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            Some(DISPATCH_MAC),
            Some(json!({ "state": "running", "lease_ttl_secs": 180 })),
        )
        .await;
    assert_eq!(resumed["state"], "running");
    let resumed_keys: Vec<&str> = resumed["conflict_locks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["key"].as_str().unwrap())
        .collect();
    assert!(
        resumed_keys.contains(&write_key.as_str()) && resumed_keys.contains(&extra_write_key),
        "resumed managed worker must re-acquire both derived and explicit repo:*:write: {resumed}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM conflict_locks WHERE key = '{write_key}'"
        )),
        2
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM conflict_locks WHERE key = '{extra_write_key}'"
        )),
        1
    );

    // Finish both managed runs to clear the table.
    for rid in [&run1_id, &run2_id] {
        t.ok(
            "PATCH",
            &format!("/v1/runs/{rid}"),
            Some(DISPATCH_MAC),
            Some(json!({ "state": "succeeded" })),
        )
        .await;
    }
    assert_eq!(t.count("SELECT COUNT(*) FROM conflict_locks"), 0);

    // 2. Interactive run holding `repo:<repo>:write` releases it on `idle` -> `waiting_external`.
    let interactive_agent = "claude:idle-lock-test";
    t.register(interactive_agent, Some(REPO), Some("main"))
        .await;
    let interactive_runs = t
        .ok(
            "GET",
            &format!("/v1/runs?agent={interactive_agent}&active=true"),
            None,
            None,
        )
        .await;
    let interactive_id = interactive_runs[0]["id"].as_str().unwrap().to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{interactive_id}"),
        None,
        Some(json!({ "conflict_keys": [{ "key": write_key, "max": 1 }] })),
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM conflict_locks"), 1);
    t.ok(
        "POST",
        &format!("/v1/agents/{interactive_agent}/state"),
        Some(interactive_agent),
        Some(json!({ "state": "idle" })),
    )
    .await;
    assert_eq!(
        t.count("SELECT COUNT(*) FROM conflict_locks"),
        0,
        "interactive idle -> waiting_external must release repo:*:write locks"
    );
    let interactive_events = t
        .ok("GET", "/v1/events?board=factory&since=0", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        interactive_events.iter().any(|e| {
            e["type"] == "run_updated"
                && e["actor"] == interactive_agent
                && e["payload"]["run_id"] == interactive_id
                && e["payload"]["from"] == "running"
                && e["payload"]["to"] == "waiting_external"
                && e["payload"]["fields"] == json!(["state", "conflict_keys"])
                && e["payload"]["released_locks"] == json!([write_key])
        }),
        "interactive idle -> waiting_external must emit Trail Rule run_updated event: {interactive_events:?}"
    );

    // 3. Pre-existing legacy `waiting_external` row in `conflict_locks` is reconciled by
    //    `sweep_runs()` with a Trail Rule `run_updated` event, and a second sweep is a no-op.
    let now_ms = t.state.now().timestamp_millis();
    t.exec(&format!(
        "INSERT INTO conflict_locks (key, run_id, max_holders, acquired_at) \
         VALUES ('{write_key}', '{interactive_id}', 1, {now_ms})"
    ));
    assert_eq!(t.count("SELECT COUNT(*) FROM conflict_locks"), 1);
    assert_eq!(t.sweep_runs(), 1);
    assert_eq!(t.count("SELECT COUNT(*) FROM conflict_locks"), 0);
    assert_eq!(t.sweep_runs(), 0, "reconciliation sweep must be idempotent");
    let events_after = t
        .ok("GET", "/v1/events?board=factory&since=0", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        events_after.iter().any(|e| {
            e["type"] == "run_updated"
                && e["payload"]["run_id"] == interactive_id
                && e["payload"]["cause"] == "waiting_external_write_lock_released"
                && e["payload"]["released_locks"] == json!([write_key])
        }),
        "expected Trail Rule event for swept waiting_external write lock: {events_after:?}"
    );
}

#[tokio::test]
async fn cancel_requested_while_live_does_not_mask_terminal_settlement() {
    use crate::ops::runs::{is_finished_managed_agent, resumed_after_terminal_run};
    use board_proto::{AgentId, RunId};

    let t = T::new();
    t.board("factory", &[REPO]).await;
    let worker = "t3:cancel-req-worker";
    t.register(worker, Some(REPO), Some("task/factory-1")).await;
    let task = t
        .task(worker, "factory", "Cancel requested while live")
        .await;

    // 1. Start a live managed run linked to `worker`.
    let run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "task_id": task,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "t3",
                "agent_id": worker,
                "state": "running",
                "lease_ttl_secs": 300
            })),
        )
        .await;
    let run_id = run["id"].as_str().unwrap().to_owned();

    // 2. Request cancellation while the run is still live: emits `run_cancelled` with
    //    `status: "cancel_requested"` and leaves the run in `running`.
    let cancel_resp = t
        .ok(
            "POST",
            &format!("/v1/runs/{run_id}/cancel"),
            Some(DISPATCH_MAC),
            Some(json!({ "reason": "stop after turn" })),
        )
        .await;
    assert_eq!(cancel_resp["state"], "running", "{cancel_resp}");
    assert!(cancel_resp["wake_id"].is_number(), "{cancel_resp}");

    // 3. While the run is still live, the agent emits an `agent_state_changed` (`to: "running"`)
    //    event with seq > the `cancel_requested` event.
    t.ok(
        "POST",
        &format!("/v1/agents/{worker}/state"),
        Some(worker),
        Some(json!({ "state": "idle" })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/agents/{worker}/state"),
        Some(worker),
        Some(json!({ "state": "running" })),
    )
    .await;

    // 4. Mark the run row terminal at the same timestamp (without a newer terminal event
    //    masking the earlier `cancel_requested` event): `cancel_requested` must NOT be treated
    //    as a terminal event, so `resumed_after_terminal_run` stays false and settlement runs.
    let now_ms = t.state.now().timestamp_millis();
    t.exec(&format!(
        "UPDATE runs SET state = 'succeeded', ended_at = {now_ms}, updated_at = {now_ms}, \
         lease_expires_at = NULL WHERE id = '{run_id}'"
    ));
    let worker_id: AgentId = worker.parse().unwrap();
    let parsed_run_id: RunId = run_id.parse().unwrap();
    let (resumed, finished) = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            Ok((
                resumed_after_terminal_run(cx, &worker_id, &parsed_run_id, now_ms, now_ms)?,
                is_finished_managed_agent(cx, &worker_id)?,
            ))
        })
        .unwrap();
    assert!(
        !resumed,
        "live cancel_requested event must not be treated as a terminal event"
    );
    assert!(
        finished,
        "cancel_requested while live must not mask is_finished_managed_agent"
    );
    assert!(
        t.sweep_runs() >= 1,
        "sweep_runs must settle worker when only cancel_requested preceded live running state"
    );
    assert_eq!(t.state_of(worker), "idle");

    // 5. Positive control: a real terminal `run_cancelled` event followed by `agent_state_changed`
    //    `to = 'running'` at the same timestamp DOES count as an interactive resume and blocks
    //    settlement.
    let worker2 = "t3:terminal-cancel-resumed";
    t.register(worker2, Some(REPO), Some("task/factory-2"))
        .await;
    let task2 = t
        .task(worker2, "factory", "Real terminal cancel then resume")
        .await;
    let run2 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "task_id": task2,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "t3",
                "agent_id": worker2,
                "state": "running",
                "lease_ttl_secs": 300
            })),
        )
        .await;
    let run2_id = run2["id"].as_str().unwrap().to_owned();
    // Terminal cancel via PATCH emits terminal `run_cancelled` (no `cancel_requested`) and settles
    // `worker2` to `idle`.
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run2_id}"),
        Some(DISPATCH_MAC),
        Some(json!({ "state": "cancelled", "reason": "stopped" })),
    )
    .await;
    assert_eq!(t.state_of(worker2), "idle");
    // Interactive resume at the same timestamp emits `agent_state_changed` (`to: "running"`)
    // with seq > terminal `run_cancelled`.
    t.ok(
        "POST",
        &format!("/v1/agents/{worker2}/state"),
        Some(worker2),
        Some(json!({ "state": "running" })),
    )
    .await;
    let worker2_id: AgentId = worker2.parse().unwrap();
    let parsed_run2_id: RunId = run2_id.parse().unwrap();
    let (resumed2, finished2) = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            Ok((
                resumed_after_terminal_run(cx, &worker2_id, &parsed_run2_id, now_ms, now_ms)?,
                is_finished_managed_agent(cx, &worker2_id)?,
            ))
        })
        .unwrap();
    assert!(
        resumed2,
        "real terminal run_cancelled followed by running state must count as resumed"
    );
    assert!(!finished2);
    assert_eq!(t.sweep_runs(), 0);
    assert_eq!(t.state_of(worker2), "running");
}

#[tokio::test]
async fn live_managed_worker_run_survives_unbounded_lease_renewals_past_24h() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.register(WORKER, Some(REPO), Some("task/factory-1")).await;
    let task_id = t.task(WORKER, "factory", "Long ACP worker task").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{task_id}/claim"),
        Some(WORKER),
        Some(json!({ "agent": WORKER })),
    )
    .await;

    let run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task_id,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "agent_id": WORKER,
                "state": "running",
                "lease_ttl_secs": 3600
            })),
        )
        .await;
    let run_id = run["id"].as_str().unwrap().to_owned();

    // Renew the managed ACP worker run lease periodically across 26 hours without ever calling
    // touch_agent (matching AGENT_BOARD_HOOKS=off): no total-duration cap, no end_unseen sweep
    // after 1h (owner_left_secs), and no owner_stale flip after 24h (owner_stale_after_secs).
    for _ in 0..52 {
        t.advance(TimeDelta::minutes(30));
        let renewed = t
            .ok(
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                Some(DISPATCH_MAC),
                Some(json!({ "lease_ttl_secs": 3600 })),
            )
            .await;
        assert_eq!(renewed["state"], "running");
        assert_eq!(t.sweep_runs(), 0);
        assert_eq!(t.end_unseen(), 0);
    }

    assert_eq!(t.state_of(WORKER), "running");
    let task = t.get_task(&task_id).await;
    assert_eq!(
        task["owner_stale"], false,
        "26h live managed worker must never be marked owner_stale"
    );

    // Once the run lease expires and is swept, end_unseen cleans up the unseen worker.
    t.advance(TimeDelta::minutes(61));
    assert_eq!(t.sweep_runs(), 1);
    assert_eq!(t.end_unseen(), 1);
    assert_eq!(t.state_of(WORKER), "ended");
}

#[tokio::test]
async fn managed_worker_starting_and_running_reject_and_auto_cancel_when_task_ineligible() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "autopilot": true, "parallel_tasks": 4 })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    t.register(WORKER, Some(REPO), None).await;
    t.register(OUTSIDER, Some(REPO), None).await;
    t.register(DISPATCH_MAC, None, None).await;

    // 1. `leased -> starting` when the task moved out of `open` (blocked) rejects with
    //    `409 claim_refused`, atomically cancels the run, releases conflict locks, and emits
    //    a Trail Rule `run_cancelled` event.
    let task1 = t.task(OUTSIDER, "factory", "Blocked before starting").await;
    let run1 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task1,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
                "conflict_keys": [{ "key": format!("task:{task1}:write"), "mode": "exclusive" }],
            })),
        )
        .await;
    let run1_id = run1["id"].as_str().unwrap().to_owned();

    // User blocks `task1` while `run1` is still `leased`.
    let v_before = t.get_task(&task1).await["version"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{task1}"),
            Some(json!({ "version": v_before, "status": "blocked", "blocked_reason": "paused" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({
                "state": "starting",
                "worktree_branch": format!("task/{task1}"),
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert!(
        v["message"].as_str().unwrap().contains(&task1)
            && v["message"].as_str().unwrap().contains("blocked"),
        "{v}"
    );
    assert!(v["next"].as_str().unwrap().contains("cancelled"), "{v}");

    let run1_after = t
        .ok("GET", &format!("/v1/runs/{run1_id}"), None, None)
        .await;
    assert_eq!(run1_after["state"], json!("cancelled"));
    assert!(run1_after.get("lease_expires_at").is_none());
    assert!(run1_after["ended_at"].is_string());
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM conflict_locks WHERE run_id = '{run1_id}'"
        )),
        0,
        "conflict locks must be released when auto-cancelling ineligible worker run"
    );

    let detail1 = t.ok("GET", &format!("/v1/tasks/{task1}"), None, None).await;
    let cancelled_ev1 = detail1["history"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "run_cancelled" && e["payload"]["run_id"] == run1_id)
        .expect("Trail Rule run_cancelled event recorded on task1");
    assert_eq!(cancelled_ev1["payload"]["from"], json!("leased"));
    assert_eq!(cancelled_ev1["payload"]["to"], json!("cancelled"));
    assert_eq!(cancelled_ev1["payload"]["attempted_to"], json!("starting"));
    assert_eq!(
        cancelled_ev1["payload"]["cause"],
        json!("task_ineligible_for_worker")
    );
    assert_eq!(cancelled_ev1["payload"]["task_status"], json!("blocked"));
    assert_eq!(
        cancelled_ev1["payload"]["worktree_branch"],
        json!(format!("task/{task1}"))
    );
    assert_eq!(
        cancelled_ev1["payload"]["released_locks"],
        json!([format!("task:{task1}:write")])
    );

    // 2. `starting -> running` when another live agent took ownership of the task into `doing`
    //    rejects with `409 claim_refused`, auto-cancels the run, and records `run_cancelled`.
    let task2 = t
        .task(OUTSIDER, "factory", "Owned by peer before running")
        .await;
    let run2 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task2,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "t3",
                "state": "leased",
            })),
        )
        .await;
    let run2_id = run2["id"].as_str().unwrap().to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run2_id}"),
        None,
        Some(json!({ "state": "starting" })),
    )
    .await;

    // Simulate another live agent taking `task2` into `doing` (e.g. user force-assigned).
    let v2 = t.get_task(&task2).await["version"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{task2}"),
            Some(json!({ "version": v2, "status": "blocked", "blocked_reason": "tmp" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let v2 = t.get_task(&task2).await["version"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{task2}"),
            Some(json!({ "version": v2, "status": "doing", "owner": OUTSIDER })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run2_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert!(
        v["message"].as_str().unwrap().contains("doing")
            && v["message"].as_str().unwrap().contains(OUTSIDER),
        "{v}"
    );
    let run2_after = t
        .ok("GET", &format!("/v1/runs/{run2_id}"), None, None)
        .await;
    assert_eq!(run2_after["state"], json!("cancelled"));
    let detail2 = t.ok("GET", &format!("/v1/tasks/{task2}"), None, None).await;
    let cancelled_ev2 = detail2["history"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "run_cancelled" && e["payload"]["run_id"] == run2_id)
        .expect("Trail Rule run_cancelled event recorded on task2");
    assert_eq!(cancelled_ev2["payload"]["from"], json!("starting"));
    assert_eq!(cancelled_ev2["payload"]["attempted_to"], json!("running"));
    assert_eq!(cancelled_ev2["payload"]["task_status"], json!("doing"));
    assert_eq!(cancelled_ev2["payload"]["task_owner"], json!(OUTSIDER));

    // 3. `leased -> starting` on an `open` task owned by a live other agent is rejected and
    //    auto-cancelled, whereas an `open` task with a stale owner is allowed.
    let live_owner = "t3:outsider2";
    t.register(live_owner, Some(REPO), None).await;
    let task3 = t
        .task(live_owner, "factory", "Open task with live owner")
        .await;
    t.state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| {
                cx.db.execute(
                    "UPDATE tasks SET owner = ?2 WHERE id = ?1",
                    rusqlite::params![task3, live_owner],
                )?;
                Ok(())
            },
        )
        .unwrap();
    let run3_live = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task3,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
            })),
        )
        .await;
    let run3_live_id = run3_live["id"].as_str().unwrap().to_owned();
    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run3_live_id}"),
            None,
            Some(json!({ "state": "starting" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert_eq!(
        t.ok("GET", &format!("/v1/runs/{run3_live_id}"), None, None)
            .await["state"],
        json!("cancelled")
    );

    // Advance past owner_stale_after_secs (24h): now `task3`'s owner is stale, so a fresh
    // managed worker run transitions `leased -> starting` cleanly.
    t.advance(TimeDelta::hours(25));
    let run3_stale = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task3,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
            })),
        )
        .await;
    let run3_stale_id = run3_stale["id"].as_str().unwrap().to_owned();
    let started = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run3_stale_id}"),
            None,
            Some(json!({ "state": "starting" })),
        )
        .await;
    assert_eq!(started["state"], json!("starting"));

    // 4. Fast ACP worker path: if the run's OWN preassigned `agent_id` already claimed the
    //    task into `doing` before `starting -> running`, the transition succeeds.
    t.register(WORKER, Some(REPO), None).await;
    let task4 = t
        .task(WORKER, "factory", "Fast ACP worker claims early")
        .await;
    let run4 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task4,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
            })),
        )
        .await;
    let run4_id = run4["id"].as_str().unwrap().to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run4_id}"),
        None,
        Some(json!({ "state": "starting", "agent_id": WORKER })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{task4}/claim"),
        Some(WORKER),
        Some(json!({ "agent": WORKER })),
    )
    .await;
    let running4 = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run4_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await;
    assert_eq!(running4["state"], json!("running"));
    assert_eq!(running4["agent_id"], json!(WORKER));
}

#[tokio::test]
async fn managed_worker_rejects_non_ready_open_tasks_on_starting_and_running() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "autopilot": true, "parallel_tasks": 4 })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    t.register(WORKER, Some(REPO), None).await;
    t.register(OUTSIDER, Some(REPO), None).await;
    t.register(DISPATCH_MAC, None, None).await;

    // 1. Open blockers attached between `leased` and `starting` (`agent-board-1165` / vps-612):
    //    task stays `open` and unowned, `ready` flips to `false`. Server rejects `leased -> starting`
    //    with `409 claim_refused`, auto-cancels the run, releases conflict locks, records zero
    //    `api_errors`, and emits Trail Rule `run_cancelled` with `open_blockers` and `task_ready`.
    let task_blocked = t
        .task(OUTSIDER, "factory", "Parent blocked post-lease")
        .await;
    let blk1 = t.task(OUTSIDER, "factory", "Child blocker 1").await;
    let blk2 = t.task(OUTSIDER, "factory", "Child blocker 2").await;
    let run1 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task_blocked,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
                "conflict_keys": [{ "key": format!("task:{task_blocked}:write"), "mode": "exclusive" }],
            })),
        )
        .await;
    let run1_id = run1["id"].as_str().unwrap().to_owned();

    let (s, v) = t
        .patch(OUTSIDER, &task_blocked, json!({ "blockers": [blk1, blk2] }))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["status"], json!("open"));
    assert_eq!(v["ready"], json!(false));

    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "starting" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    let msg = v["message"].as_str().unwrap();
    assert!(
        msg.contains("waits on") && msg.contains(&blk1) && msg.contains(&blk2),
        "expected blocker detail in refusal message: {v}"
    );
    let run1_after = t
        .ok("GET", &format!("/v1/runs/{run1_id}"), None, None)
        .await;
    assert_eq!(run1_after["state"], json!("cancelled"));
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM conflict_locks WHERE run_id = '{run1_id}'"
        )),
        0
    );
    let detail1 = t
        .ok("GET", &format!("/v1/tasks/{task_blocked}"), None, None)
        .await;
    let ev1 = detail1["history"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "run_cancelled" && e["payload"]["run_id"] == run1_id)
        .expect("Trail Rule run_cancelled recorded for newly blocked task");
    assert_eq!(ev1["payload"]["from"], json!("leased"));
    assert_eq!(ev1["payload"]["to"], json!("cancelled"));
    assert_eq!(ev1["payload"]["attempted_to"], json!("starting"));
    assert_eq!(ev1["payload"]["cause"], json!("task_ineligible_for_worker"));
    assert_eq!(ev1["payload"]["task_status"], json!("open"));
    assert_eq!(ev1["payload"]["task_ready"], json!(false));
    assert_eq!(ev1["payload"]["task_auto"], json!(true));
    assert_eq!(ev1["payload"]["open_blockers"], json!([blk1, blk2]));

    // 2. Dropped blocker also keeps task non-ready and rejects `leased -> starting`.
    let dropped_blk = t.task(OUTSIDER, "factory", "Dropped blocker").await;
    let v_drop = t.get_task(&dropped_blk).await["version"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{dropped_blk}"),
            Some(json!({ "version": v_drop, "status": "dropped" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let task_dropped_blk = t
        .task(OUTSIDER, "factory", "Task waiting on dropped blocker")
        .await;
    let run2 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task_dropped_blk,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
            })),
        )
        .await;
    let run2_id = run2["id"].as_str().unwrap().to_owned();
    let (s, v) = t
        .patch(
            OUTSIDER,
            &task_dropped_blk,
            json!({ "blockers": [dropped_blk] }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run2_id}"),
            None,
            Some(json!({ "state": "starting" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert!(
        v["message"].as_str().unwrap().contains(&dropped_blk)
            && v["message"].as_str().unwrap().contains("dropped"),
        "{v}"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/runs/{run2_id}"), None, None)
            .await["state"],
        json!("cancelled")
    );

    // 3. `auto=false` flipped after `leased` rejects `leased -> starting` even though `ready=true`.
    let task_manual = t
        .task(OUTSIDER, "factory", "Flipped to manual post-lease")
        .await;
    let run3 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task_manual,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
            })),
        )
        .await;
    let run3_id = run3["id"].as_str().unwrap().to_owned();
    let (s, v) = t
        .patch(OUTSIDER, &task_manual, json!({ "auto": false }))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["ready"], json!(true));
    assert_eq!(v["auto"], json!(false));

    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run3_id}"),
            None,
            Some(json!({ "state": "starting" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert!(v["message"].as_str().unwrap().contains("auto=false"), "{v}");
    let detail3 = t
        .ok("GET", &format!("/v1/tasks/{task_manual}"), None, None)
        .await;
    let ev3 = detail3["history"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "run_cancelled" && e["payload"]["run_id"] == run3_id)
        .expect("Trail Rule run_cancelled recorded for auto=false task");
    assert_eq!(ev3["payload"]["task_auto"], json!(false));

    // 4. Future `not_before` set after `leased` rejects `leased -> starting`.
    let task_deferred = t.task(OUTSIDER, "factory", "Deferred post-lease").await;
    let run4 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task_deferred,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
            })),
        )
        .await;
    let run4_id = run4["id"].as_str().unwrap().to_owned();
    let future_at = super::iso(t.state.now() + TimeDelta::hours(1));
    let (s, v) = t
        .patch(OUTSIDER, &task_deferred, json!({ "not_before": future_at }))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["ready"], json!(false));

    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run4_id}"),
            None,
            Some(json!({ "state": "starting" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert!(
        v["message"].as_str().unwrap().contains("not_before="),
        "{v}"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/runs/{run4_id}"), None, None)
            .await["state"],
        json!("cancelled")
    );

    // 5. Open blocker attached between `starting` and `running` while task is still `open`
    //    (worker not yet claimed) rejects `starting -> running` and auto-cancels the run.
    let task_mid_start = t
        .task(OUTSIDER, "factory", "Blocked between starting and running")
        .await;
    let run5 = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "factory",
                "task_id": task_mid_start,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "t3",
                "state": "leased",
            })),
        )
        .await;
    let run5_id = run5["id"].as_str().unwrap().to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run5_id}"),
        None,
        Some(json!({ "state": "starting" })),
    )
    .await;
    let (s, v) = t
        .patch(OUTSIDER, &task_mid_start, json!({ "blockers": [blk1] }))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/runs/{run5_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert!(
        v["message"].as_str().unwrap().contains("waits on")
            && v["message"].as_str().unwrap().contains(&blk1),
        "{v}"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/runs/{run5_id}"), None, None)
            .await["state"],
        json!("cancelled")
    );

    // 6. None of these expected startup auto-cancel refusals may pollute `api_errors`.
    assert_eq!(
        t.count("SELECT COUNT(*) FROM api_errors"),
        0,
        "expected zero api_errors rows from managed worker readiness auto-cancels"
    );
}

#[tokio::test]
async fn non_resumable_non_t3_managed_runs_settle_agents_to_ended_while_t3_settles_to_idle() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.register(DISPATCH_MAC, Some(REPO), None).await;

    for (agent_id, runtime, runner, expected_state) in [
        ("pi:worker-1", "pi", "pi", "ended"),
        ("opencode:worker-2", "opencode", "opencode", "ended"),
        ("herder:worker-3", "herder", "herder", "ended"),
        ("acp:worker-4", "acp", "acp", "ended"),
        ("t3:worker-5", "claude", "t3", "idle"),
    ] {
        let reg = t
            .ok(
                "POST",
                "/v1/agents",
                Some(agent_id),
                Some(json!({
                    "id": agent_id,
                    "runtime": runtime,
                    "device": "mac",
                    "repo": REPO,
                })),
            )
            .await;
        assert_eq!(reg["id"], agent_id);
        assert_eq!(reg["runtime"], runtime);

        let tid = t
            .task(agent_id, "factory", &format!("Task for {runner}"))
            .await;
        let run = t
            .ok(
                "POST",
                "/v1/runs",
                Some(DISPATCH_MAC),
                Some(json!({
                    "board": "factory",
                    "task_id": tid,
                    "kind": "worker",
                    "origin": "managed",
                    "device": "mac",
                    "runner": runner,
                    "state": "running",
                    "agent_id": agent_id,
                })),
            )
            .await;
        let run_id = run["id"].as_str().unwrap();

        t.ok(
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            Some(DISPATCH_MAC),
            Some(json!({ "state": "succeeded" })),
        )
        .await;

        let agent = t
            .ok("GET", &format!("/v1/agents/{agent_id}"), None, None)
            .await;
        assert_eq!(
            agent["state"], expected_state,
            "runner={runner} agent={agent_id}: expected terminal agent state {expected_state}, got {agent}"
        );
    }

    // Background sweeper also settles stuck `running` non-T3 runners to `ended` and `t3` to `idle`.
    for (agent_id, runtime, runner, expected_state) in [
        ("pi:swept-1", "pi", "pi", "ended"),
        ("t3:swept-2", "claude", "t3", "idle"),
    ] {
        t.ok(
            "POST",
            "/v1/agents",
            Some(agent_id),
            Some(json!({
                "id": agent_id,
                "runtime": runtime,
                "device": "mac",
                "repo": REPO,
            })),
        )
        .await;
        let run = t
            .ok(
                "POST",
                "/v1/runs",
                Some(DISPATCH_MAC),
                Some(json!({
                    "board": "factory",
                    "kind": "goal",
                    "origin": "managed",
                    "device": "mac",
                    "runner": runner,
                    "state": "running",
                    "agent_id": agent_id,
                })),
            )
            .await;
        let run_id = run["id"].as_str().unwrap().to_owned();
        // Simulate a finished run whose agent row was still stuck in `running`.
        let agent_id_owned = agent_id.to_owned();
        t.state
            .write(move |cx| {
                let now = cx.now_ms();
                cx.db.execute(
                    "UPDATE runs SET state = 'succeeded', ended_at = ?2, updated_at = ?2 WHERE id = ?1",
                    rusqlite::params![run_id, now],
                )?;
                cx.db.execute(
                    "UPDATE agents SET state = 'running', last_seen = ?2 WHERE id = ?1",
                    rusqlite::params![agent_id_owned, now - 5_000],
                )?;
                Ok(())
            })
            .await
            .unwrap();
        let settled = t
            .state
            .write(crate::ops::runs::sweep_finished_managed_agents)
            .await
            .unwrap();
        assert_eq!(settled, 1, "runner={runner}");
        let agent = t
            .ok("GET", &format!("/v1/agents/{agent_id}"), None, None)
            .await;
        assert_eq!(agent["state"], expected_state, "swept runner={runner}");
    }
}

#[tokio::test]
async fn managed_terminal_state_honors_device_runner_capability_overrides() {
    let t = T::new();
    t.board("factory", &[REPO]).await;

    let cap_dev = "cap-runner";
    let cap_tok = create_device(&t, cap_dev).await;
    let dispatch_cap = format!("dispatch:{cap_dev}");
    let (hs, hv) = send_as_device(
        &t,
        &cap_tok,
        "PUT",
        &format!("/v1/devices/{cap_dev}/heartbeat"),
        None,
        Some(json!({
            "role": "runner",
            "os": "macos",
            "arch": "aarch64",
            "capacity": { "weight_units": 8 },
            "free_units": 8,
            "runners": ["pi", "t3", "custom-harness"],
            "capabilities": [
                "runner:pi:resumable",
                "runner:custom-harness:resumable",
                "runner:t3:oneshot"
            ],
            "repos": [REPO],
            "protocol_features": ["v1-json"]
        })),
    )
    .await;
    assert_eq!(hs, 200, "{hv}");

    // Direct settle via `PATCH /v1/runs/{id}` honors `runner:<name>:resumable` -> `idle`
    // and `runner:t3:oneshot` -> `ended`.
    for (agent_id, runtime, runner, expected_state) in [
        ("pi:resumable-1", "pi", "pi", "idle"),
        ("acp:custom-1", "acp", "custom-harness", "idle"),
        ("t3:oneshot-1", "claude", "t3", "ended"),
    ] {
        let (rs, rv) = send_as_device(
            &t,
            &cap_tok,
            "POST",
            "/v1/agents",
            Some(agent_id),
            Some(json!({
                "id": agent_id,
                "runtime": runtime,
                "device": cap_dev,
                "repo": REPO,
            })),
        )
        .await;
        assert_eq!(rs, 200, "{rv}");

        let (cs, run) = send_as_device(
            &t,
            &cap_tok,
            "POST",
            "/v1/runs",
            Some(&dispatch_cap),
            Some(json!({
                "board": "factory",
                "kind": "goal",
                "origin": "managed",
                "device": cap_dev,
                "runner": runner,
                "state": "running",
                "agent_id": agent_id,
            })),
        )
        .await;
        assert_eq!(cs, 200, "{run}");
        let run_id = run["id"].as_str().unwrap();

        let (ps, pv) = send_as_device(
            &t,
            &cap_tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            Some(&dispatch_cap),
            Some(json!({ "state": "succeeded" })),
        )
        .await;
        assert_eq!(ps, 200, "{pv}");

        let agent = t
            .ok("GET", &format!("/v1/agents/{agent_id}"), None, None)
            .await;
        assert_eq!(
            agent["state"], expected_state,
            "PATCH settle runner={runner} agent={agent_id}: expected {expected_state}, got {agent}"
        );
    }

    // Background sweeper also reads `devices.capabilities_json` and honors the overrides.
    for (agent_id, runtime, runner, expected_state) in [
        ("pi:resumable-swept", "pi", "pi", "idle"),
        ("t3:oneshot-swept", "claude", "t3", "ended"),
    ] {
        let (rs, rv) = send_as_device(
            &t,
            &cap_tok,
            "POST",
            "/v1/agents",
            Some(agent_id),
            Some(json!({
                "id": agent_id,
                "runtime": runtime,
                "device": cap_dev,
                "repo": REPO,
            })),
        )
        .await;
        assert_eq!(rs, 200, "{rv}");

        let (cs, run) = send_as_device(
            &t,
            &cap_tok,
            "POST",
            "/v1/runs",
            Some(&dispatch_cap),
            Some(json!({
                "board": "factory",
                "kind": "goal",
                "origin": "managed",
                "device": cap_dev,
                "runner": runner,
                "state": "running",
                "agent_id": agent_id,
            })),
        )
        .await;
        assert_eq!(cs, 200, "{run}");
        let run_id = run["id"].as_str().unwrap().to_owned();
        let agent_id_owned = agent_id.to_owned();
        t.state
            .write(move |cx| {
                let now = cx.now_ms();
                cx.db.execute(
                    "UPDATE runs SET state = 'succeeded', ended_at = ?2, updated_at = ?2 WHERE id = ?1",
                    rusqlite::params![run_id, now],
                )?;
                cx.db.execute(
                    "UPDATE agents SET state = 'running', last_seen = ?2 WHERE id = ?1",
                    rusqlite::params![agent_id_owned, now - 5_000],
                )?;
                Ok(())
            })
            .await
            .unwrap();

        let settled = t
            .state
            .write(crate::ops::runs::sweep_finished_managed_agents)
            .await
            .unwrap();
        assert_eq!(settled, 1, "swept runner={runner}");
        let agent = t
            .ok("GET", &format!("/v1/agents/{agent_id}"), None, None)
            .await;
        assert_eq!(
            agent["state"], expected_state,
            "sweep settle runner={runner} agent={agent_id}: expected {expected_state}, got {agent}"
        );
    }
}

#[tokio::test]
async fn run_reason_persists_across_patch_cancel_waiting_merge_and_sweep_expired() {
    let t = T::new();
    let linux_token = create_device(&t, "linux-runner").await;
    t.board("factory", &[REPO]).await;
    t.register(WORKER, Some(REPO), Some("task/factory-1")).await;
    let task_id = t.task(WORKER, "factory", "Persist run reason").await;

    // 1. PATCH /v1/runs/{id} persists reason on waiting_external, keeps it across pure
    //    lease-renewal heartbeats (without spamming events), updates on failure, and
    //    preserves it on post-terminal metadata patches.
    let run1 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_id,
                "board": "factory",
                "kind": "merge",
                "origin": "managed",
                "device": "mac",
                "runner": "deterministic",
                "state": "running",
                "lease_ttl_secs": 180
            })),
        )
        .await;
    let run1_id = run1["id"].as_str().unwrap().to_owned();
    assert!(
        run1.get("reason").is_none(),
        "unset reason must be omitted: {run1}"
    );

    let waiting = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "reason": "waiting on PR #42 checks"
            })),
        )
        .await;
    assert_eq!(waiting["state"], "waiting_external");
    assert_eq!(waiting["reason"], "waiting on PR #42 checks");

    // Pure lease renewal heartbeat (no reason sent) keeps reason intact and emits no event.
    let seq_before = t.count("SELECT MAX(seq) FROM events");
    t.advance(TimeDelta::seconds(30));
    let renewed = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "lease_ttl_secs": 300 })),
        )
        .await;
    assert_eq!(renewed["reason"], "waiting on PR #42 checks");
    assert_eq!(t.count("SELECT MAX(seq) FROM events"), seq_before);

    // Transitioning to failed with a new reason updates it; post-terminal metadata patch preserves it.
    let failed = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({
                "state": "failed",
                "reason": "gh pr merge failed: required checks red"
            })),
        )
        .await;
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["reason"], "gh pr merge failed: required checks red");

    let archived = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "transcript_uri": "s3://archive/run1.jsonl" })),
        )
        .await;
    assert_eq!(
        archived["reason"],
        "gh pr merge failed: required checks red"
    );

    let fetched = t
        .ok("GET", &format!("/v1/runs/{run1_id}"), None, None)
        .await;
    assert_eq!(fetched["reason"], "gh pr merge failed: required checks red");

    // 2. Resuming from waiting_external -> running or finishing succeeded without a new
    //    reason clears the stale wait reason.
    let run_ok = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_id,
                "board": "factory",
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "running",
                "lease_ttl_secs": 180
            })),
        )
        .await;
    let run_ok_id = run_ok["id"].as_str().unwrap().to_owned();
    let parked = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run_ok_id}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "reason": "waiting on external tool"
            })),
        )
        .await;
    assert_eq!(parked["reason"], "waiting on external tool");
    let resumed = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run_ok_id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await;
    assert!(
        resumed.get("reason").is_none(),
        "resuming from waiting_external without reason should clear stale wait reason: {resumed}"
    );
    let succeeded = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{run_ok_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await;
    assert!(succeeded.get("reason").is_none(), "{succeeded}");

    // 3. POST /v1/runs/{id}/cancel persists reason on both immediate-cancel (queued)
    //    and active-run (sticky wake) paths.
    let queued = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_id,
                "board": "factory",
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "queued"
            })),
        )
        .await;
    let queued_id = queued["id"].as_str().unwrap().to_owned();
    let cancel_q = t
        .ok(
            "POST",
            &format!("/v1/runs/{queued_id}/cancel"),
            None,
            Some(json!({ "reason": "superseded by newer branch" })),
        )
        .await;
    assert_eq!(cancel_q["state"], "cancelled");
    let queued_after = t
        .ok("GET", &format!("/v1/runs/{queued_id}"), None, None)
        .await;
    assert_eq!(queued_after["state"], "cancelled");
    assert_eq!(queued_after["reason"], "superseded by newer branch");

    let active_run = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_id,
                "board": "factory",
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "running",
                "lease_ttl_secs": 300
            })),
        )
        .await;
    let active_id = active_run["id"].as_str().unwrap().to_owned();
    let cancel_a = t
        .ok(
            "POST",
            &format!("/v1/runs/{active_id}/cancel"),
            None,
            Some(json!({ "reason": "operator cancelled active run" })),
        )
        .await;
    assert_eq!(cancel_a["state"], "running");
    assert!(cancel_a["wake_id"].is_number());
    let active_after = t
        .ok("GET", &format!("/v1/runs/{active_id}"), None, None)
        .await;
    assert_eq!(active_after["reason"], "operator cancelled active run");

    // 4. cancel_waiting_merge_run_row (triggered when a task leaves review or becomes
    //    obsolete during sweep) persists reason onto runs.
    let merge_task_id = t
        .task(WORKER, "factory", "Waiting merge cancel reason")
        .await;
    let claimed_merge_task = t
        .ok(
            "POST",
            &format!("/v1/tasks/{merge_task_id}/claim"),
            Some(WORKER),
            Some(json!({ "agent": WORKER })),
        )
        .await;
    let in_review = t
        .ok(
            "PATCH",
            &format!("/v1/tasks/{merge_task_id}"),
            Some(WORKER),
            Some(json!({ "agent": WORKER, "status": "review", "version": claimed_merge_task["version"] })),
        )
        .await;
    let waiting_merge = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": merge_task_id,
                "board": "factory",
                "kind": "merge",
                "origin": "managed",
                "device": "mac",
                "runner": "deterministic",
                "state": "running",
                "lease_ttl_secs": 1800
            })),
        )
        .await;
    let waiting_merge_id = waiting_merge["id"].as_str().unwrap().to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{waiting_merge_id}"),
        None,
        Some(json!({
            "state": "waiting_external",
            "reason": "waiting on PR checks"
        })),
    )
    .await;
    // Moving the task out of review triggers cancel_waiting_merge_runs_for_task -> cancel_waiting_merge_run_row.
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{merge_task_id}"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "status": "open", "version": in_review["version"] })),
    )
    .await;
    let merge_after = t
        .ok("GET", &format!("/v1/runs/{waiting_merge_id}"), None, None)
        .await;
    assert_eq!(merge_after["state"], "cancelled");
    assert!(
        merge_after["reason"]
            .as_str()
            .is_some_and(|r| !r.is_empty()),
        "expected persisted cancellation reason on waiting merge run: {merge_after}"
    );

    // 5. sweep_expired persists clear lease-expired AND stale-device reasons onto runs.
    let stale_waiting = send_as_device(
        &t,
        &linux_token,
        "POST",
        "/v1/runs",
        Some("dispatch:linux-runner"),
        Some(json!({
            "task_id": task_id,
            "board": "factory",
            "kind": "worker",
            "origin": "managed",
            "device": "linux-runner",
            "runner": "acp",
            "state": "running",
            "lease_ttl_secs": 3600
        })),
    )
    .await;
    assert_eq!(stale_waiting.0, 200, "{}", stale_waiting.1);
    let stale_waiting_id = stale_waiting.1["id"].as_str().unwrap().to_owned();
    let (ps, pv) = send_as_device(
        &t,
        &linux_token,
        "PATCH",
        &format!("/v1/runs/{stale_waiting_id}"),
        Some("dispatch:linux-runner"),
        Some(json!({
            "state": "waiting_external",
            "reason": "waiting for user reply"
        })),
    )
    .await;
    assert_eq!(ps, 200, "{pv}");

    // Advance past active_id's 300s lease AND past default 600s sticky_grace_secs (with
    // linux-runner never heartbeating), while stale_waiting's 3600s lease is still live.
    t.advance(TimeDelta::seconds(700));
    assert!(t.sweep_runs() >= 2);

    let lease_orphaned = t
        .ok("GET", &format!("/v1/runs/{active_id}"), None, None)
        .await;
    assert_eq!(lease_orphaned["state"], "orphaned");
    assert_eq!(lease_orphaned["reason"], "lease expired on mac");

    let stale_orphaned = t
        .ok("GET", &format!("/v1/runs/{stale_waiting_id}"), None, None)
        .await;
    assert_eq!(stale_orphaned["state"], "orphaned");
    assert!(
        stale_orphaned["reason"]
            .as_str()
            .is_some_and(|r| r.contains("linux-runner") && r.contains("stale")),
        "expected stale-device orphan reason: {stale_orphaned}"
    );

    // 6. GET /v1/runs list returns persisted reasons for all runs.
    let all_runs = t
        .ok("GET", "/v1/runs?board=factory", None, None)
        .await
        .as_array()
        .unwrap()
        .clone();
    let find_reason = |rid: &str| -> Option<String> {
        all_runs
            .iter()
            .find(|r| r["id"] == rid)
            .and_then(|r| r.get("reason"))
            .and_then(|v| v.as_str())
            .map(str::to_owned)
    };
    assert_eq!(
        find_reason(&run1_id).as_deref(),
        Some("gh pr merge failed: required checks red")
    );
    assert_eq!(
        find_reason(&queued_id).as_deref(),
        Some("superseded by newer branch")
    );
    assert_eq!(
        find_reason(&active_id).as_deref(),
        Some("lease expired on mac")
    );
    assert!(
        find_reason(&stale_waiting_id)
            .as_deref()
            .is_some_and(|r| r.contains("stale"))
    );
    assert_eq!(find_reason(&run_ok_id), None);
}

#[tokio::test]
async fn sweep_cancels_waiting_external_worker_on_paused_auto_false_task_without_open_ask() {
    let t = T::new();
    t.board("vps", &[REPO]).await;
    let worker_paused = "antigravity:worker-paused";
    let worker_auto = "antigravity:worker-auto";
    let worker_quota = "antigravity:worker-quota";
    for a in [worker_paused, worker_auto, worker_quota] {
        t.register_as(a, "antigravity", Some(REPO), None).await;
    }

    // 1. Worker on a task with an open ask -> blocked -> waiting_external.
    let task_paused = t.task(worker_paused, "vps", "Paused VPS task").await;
    assert_eq!(t.claim(worker_paused, &task_paused).await.0, 200);
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(worker_paused),
            Some(json!({
                "agent": worker_paused,
                "board": "vps",
                "task": task_paused,
                "kind": "decision",
                "question": "Continue or pause?",
                "options": ["Pause vps task for later", "Continue"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    assert_eq!(
        t.patch(
            worker_paused,
            &task_paused,
            json!({
                "status": "blocked",
                "auto": false,
                "blocked_reason": format!("waiting on ask #{ask_id}")
            })
        )
        .await
        .0,
        200
    );
    let run_paused_id = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_paused,
                "board": "vps",
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "agent_id": worker_paused,
                "state": "running",
                "lease_ttl_secs": 3600,
                "conflict_keys": [{ "key": "custom:vps-lock", "max": 1 }]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run_paused_id}"),
        None,
        Some(json!({ "state": "waiting_external", "lease_ttl_secs": 3600 })),
    )
    .await;

    // 2. Control run A: blocked with `auto = true` (not paused) -> must stay waiting_external.
    let task_auto = t
        .task_with(
            worker_auto,
            json!({ "board": "vps", "title": "Auto blocked task", "auto": true }),
        )
        .await;
    assert_eq!(t.claim(worker_auto, &task_auto).await.0, 200);
    assert_eq!(
        t.patch(
            worker_auto,
            &task_auto,
            json!({ "status": "blocked", "blocked_reason": "waiting on external event" })
        )
        .await
        .0,
        200
    );
    let run_auto_id = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_auto,
                "board": "vps",
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "agent_id": worker_auto,
                "state": "running",
                "lease_ttl_secs": 3600
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run_auto_id}"),
        None,
        Some(json!({ "state": "waiting_external", "lease_ttl_secs": 3600 })),
    )
    .await;

    // 3. Control run B: paused on quota reset (`paused_until > now`) -> must stay waiting_external.
    let task_quota = t.task(worker_quota, "vps", "Quota paused task").await;
    assert_eq!(t.claim(worker_quota, &task_quota).await.0, 200);
    assert_eq!(
        t.patch(
            worker_quota,
            &task_quota,
            json!({
                "status": "blocked",
                "auto": false,
                "blocked_reason": "waiting on quota reset"
            })
        )
        .await
        .0,
        200
    );
    let run_quota_id = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_quota,
                "board": "vps",
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "agent_id": worker_quota,
                "state": "running",
                "lease_ttl_secs": 3600
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run_quota_id}"),
        None,
        Some(json!({ "state": "waiting_external", "lease_ttl_secs": 3600 })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/agents/{worker_quota}/state"),
        Some(worker_quota),
        Some(json!({
            "state": "paused",
            "paused_until": super::iso(t.state.now() + TimeDelta::hours(2))
        })),
    )
    .await;

    // While ask_id is still open, sweep_runs preserves run_paused_id.
    let swept_before = t.sweep_runs();
    let runs_before = t.ok("GET", "/v1/runs", None, None).await;
    assert_eq!(
        swept_before, 0,
        "unexpected sweep before answer: {runs_before}"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/runs/{run_paused_id}"), None, None)
            .await["state"],
        "waiting_external"
    );

    // User answers ask_id (creating an undelivered `answered` sticky wake): sweep_runs STILL
    // preserves run_paused_id until the worker receives/acks the wake.
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "Pause vps task for later" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(t.sweep_runs(), 0);
    assert_eq!(
        t.ok("GET", &format!("/v1/runs/{run_paused_id}"), None, None)
            .await["state"],
        "waiting_external"
    );

    // Once the sticky wake is delivered/acked, sweep_runs cancels run_paused_id cleanly with
    // Trail Rule event, releases conflict locks, settles the ACP agent to ended, and leaves
    // the auto=true and quota-paused controls untouched.
    let wakes = t.ok("GET", "/v1/devices/mac/wakes", None, None).await;
    let wake_id = wakes[0]["id"].as_i64().unwrap();
    t.ok("POST", &format!("/v1/wakes/{wake_id}/ack"), None, None)
        .await;

    assert_eq!(t.sweep_runs(), 1);
    let cancelled = t
        .ok("GET", &format!("/v1/runs/{run_paused_id}"), None, None)
        .await;
    assert_eq!(cancelled["state"], "cancelled");
    assert!(
        cancelled["reason"]
            .as_str()
            .is_some_and(|r| r.contains(&task_paused) && r.contains("auto=false")),
        "expected paused cancellation reason: {cancelled}"
    );
    assert!(
        cancelled
            .get("conflict_locks")
            .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty)),
        "conflict locks must be released on cancellation: {cancelled}"
    );
    assert_eq!(
        t.state_of(worker_paused),
        "ended",
        "ACP agent must be settled to ended when paused worker run is cancelled"
    );
    // Trail Rule `run_cancelled` event recorded with cause.
    let cancel_events: Vec<Value> = t
        .strings(&format!(
            "SELECT payload FROM events WHERE type = 'run_cancelled' \
             AND task = '{task_paused}' ORDER BY seq"
        ))
        .iter()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert!(
        cancel_events.iter().any(|p| {
            p["run_id"] == run_paused_id
                && p["cause"] == "task_paused_no_open_ask"
                && p["to"] == "cancelled"
        }),
        "expected Trail Rule run_cancelled event: {cancel_events:?}"
    );
    // Control runs remain waiting_external.
    assert_eq!(
        t.ok("GET", &format!("/v1/runs/{run_auto_id}"), None, None)
            .await["state"],
        "waiting_external"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/runs/{run_quota_id}"), None, None)
            .await["state"],
        "waiting_external"
    );
}
