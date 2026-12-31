//! Comprehensive tests for Slice 2.1 (`POST /v1/dispatch/claim`, Admission, Filter/Taints,
//! Multifactor Score/Fair-Share/Backfill, `conflict_keys`, unified verdict/triage/merge/
//! housekeeping/goal/command claiming, 3m lease expiry, and sticky wake delivery & fallback).

use chrono::TimeDelta;
use serde_json::{Value, json};

use super::{REPO, T, check};

const WORKER: &str = "t3:worker";
const REVIEWER: &str = "t3:reviewer";
const ASKER: &str = "t3:asker";
const DISPATCH_MAC: &str = "dispatch:mac";

async fn create_device(t: &T, name: &str) -> String {
    let (s, v) = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": name })))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    v["token"].as_str().unwrap().to_owned()
}

async fn send_as(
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

async fn autopilot_board(t: &T, slug: &str, repos: &[&str], parallel_tasks: u32) {
    t.board(slug, repos).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/boards/{slug}"),
            Some(json!({
                "autopilot": true,
                "parallel_tasks": parallel_tasks
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
}

async fn claim_as(t: &T, token: &str, body: Value) -> (u16, Value) {
    send_as(t, token, "POST", "/v1/dispatch/claim", None, Some(body)).await
}

fn default_claim_body(device: &str, free_units: u32, repos: &[&str]) -> Value {
    json!({
        "device": device,
        "free_units": free_units,
        "runners": ["acp", "deterministic", "t3"],
        "capabilities": ["git:cloneable"],
        "repos": repos,
    })
}

async fn make_reviewed_task(t: &T, board: &str, title: &str, pass_note: Option<&str>) -> String {
    let task_id = t.task(WORKER, board, title).await;
    assert_eq!(t.claim(WORKER, &task_id).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    // Worker notes the PR and finishes its turn (idle) so the Review readiness gate admits it.
    t.ok(
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/1"
        })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "idle" })),
    )
    .await;
    if let Some(text) = pass_note {
        let rev_run = t
            .ok(
                "POST",
                "/v1/runs",
                Some(DISPATCH_MAC),
                Some(json!({
                    "task_id": task_id,
                    "kind": "review",
                    "device": "mac",
                    "runner": "acp",
                    "agent_id": REVIEWER,
                    "state": "running"
                })),
            )
            .await;
        let run_id = rev_run["id"].as_str().unwrap();
        t.ok(
            "POST",
            &format!("/v1/tasks/{task_id}/notes"),
            Some(REVIEWER),
            Some(json!({ "agent": REVIEWER, "kind": "decision", "text": text })),
        )
        .await;
        t.ok(
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            Some(DISPATCH_MAC),
            Some(json!({ "state": "succeeded" })),
        )
        .await;
    }
    task_id
}

#[tokio::test]
async fn dispatch_claim_auth_validation_and_drain_handling() {
    let t = T::new();
    let other_tok = create_device(&t, "runner-b").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "factory", &[REPO], 2).await;
    let _task = t.task(WORKER, "factory", "Ready work").await;

    // Device token (`mac`) cannot claim for another device (`runner-b`).
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/dispatch/claim",
            None,
            Some(default_claim_body("runner-b", 4, &[REPO])),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // Ordinary worker agent header cannot claim managed runs.
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/dispatch/claim",
            Some(WORKER),
            Some(default_claim_body("mac", 4, &[REPO])),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // Unknown or interactive RunKind in supported_kinds -> 400 invalid.
    for bad_kind in ["quantum", "interactive"] {
        let (code, err, v) = t
            .fail(
                "POST",
                "/v1/dispatch/claim",
                None,
                Some(json!({
                    "device": "mac",
                    "free_units": 4,
                    "runners": ["acp"],
                    "supported_kinds": [bad_kind]
                })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{bad_kind}: {v}");
    }

    // Revoked device -> 404 not_found (via user token).
    let (s, _) = t
        .as_user("DELETE", "/v1/admin/devices/runner-b", None)
        .await;
    assert_eq!(s.as_u16(), 204);
    let (s, v) = t
        .as_user(
            "POST",
            "/v1/dispatch/claim",
            Some(default_claim_body("runner-b", 4, &[REPO])),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (404, Some("not_found")),
        "{v}"
    );
    // Revoked token itself -> 401 unauthorized.
    let (s, _) = claim_as(&t, &other_tok, default_claim_body("runner-b", 4, &[REPO])).await;
    assert_eq!(s, 401);

    // Draining device returns empty `claimed` with `drain` hold summary.
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mac",
            Some(json!({ "drain": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let resp = t
        .ok(
            "POST",
            "/v1/dispatch/claim",
            Some(DISPATCH_MAC),
            Some(default_claim_body("mac", 4, &[REPO])),
        )
        .await;
    assert!(resp["claimed"].as_array().unwrap().is_empty());
    assert_eq!(resp["holds_summary"][0]["reason"], "drain");
}

#[tokio::test]
async fn concurrent_claim_race_grants_strictly_one_winner_for_tasks_and_off_autopilot_verdicts() {
    let t = T::new();
    let tok_a = create_device(&t, "mac-pro").await;
    let tok_b = create_device(&t, "mac-air").await;
    t.register(WORKER, Some(REPO), None).await;

    // 1. Concurrent worker race on one autopilot task.
    autopilot_board(&t, "factory", &[REPO], 2).await;
    let task_id = t.task(WORKER, "factory", "Single ready task").await;

    let (r1, r2) = tokio::join!(
        claim_as(&t, &tok_a, default_claim_body("mac-pro", 4, &[REPO])),
        claim_as(&t, &tok_b, default_claim_body("mac-air", 4, &[REPO])),
    );
    assert_eq!(r1.0, 200, "{}", r1.1);
    assert_eq!(r2.0, 200, "{}", r2.1);
    let c1 = r1.1["claimed"].as_array().unwrap();
    let c2 = r2.1["claimed"].as_array().unwrap();
    assert_eq!(c1.len() + c2.len(), 1, "strictly one device wins the task");
    let winner = if c1.len() == 1 { &c1[0] } else { &c2[0] };
    assert_eq!(winner["task_id"], task_id);
    assert_eq!(winner["run"]["kind"], "worker");
    assert_eq!(winner["run"]["state"], "leased");
    assert!(winner["run"]["lease_expires_at"].is_string());

    // 2. Off-autopilot verdict race (agent-board-650): board has autopilot=false,
    //    verdict_judges=true, and 6 pending proposals under no parent. Two home devices
    //    race simultaneously -> strictly ONE claims a batched verdict run (5 oldest)!
    t.board("manual", &[REPO]).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/manual",
            Some(json!({
                "autopilot": false,
                "verdict_judges": true,
                "home_devices": ["mac-pro", "mac-air"]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let mut prop_ids = Vec::new();
    for i in 1..=6 {
        t.advance(TimeDelta::seconds(1));
        let pid = t
            .task_with(
                WORKER,
                json!({
                    "board": "manual",
                    "title": format!("Proposal {i}"),
                    "body": format!("Proposal: improvement {i}")
                }),
            )
            .await;
        prop_ids.push(pid);
    }

    let (v1, v2) = tokio::join!(
        claim_as(&t, &tok_a, default_claim_body("mac-pro", 4, &[REPO])),
        claim_as(&t, &tok_b, default_claim_body("mac-air", 4, &[REPO])),
    );
    assert_eq!(v1.0, 200, "{}", v1.1);
    assert_eq!(v2.0, 200, "{}", v2.1);
    let vc1 = v1.1["claimed"].as_array().unwrap();
    let vc2 = v2.1["claimed"].as_array().unwrap();
    assert_eq!(
        vc1.len() + vc2.len(),
        1,
        "agent-board-650: strictly one home device wins the off-autopilot verdict batch"
    );
    let verdict = if vc1.len() == 1 { &vc1[0] } else { &vc2[0] };
    assert_eq!(verdict["run"]["kind"], "verdict");
    assert_eq!(verdict["board"], "manual");
    let batched: Vec<&str> = verdict["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap())
        .collect();
    assert_eq!(batched.len(), 5, "batched up to 5 oldest proposals");
    assert_eq!(
        batched,
        prop_ids[..5].iter().map(String::as_str).collect::<Vec<_>>()
    );

    // Turning verdict_judges off prevents claiming proposals on another off-autopilot board.
    t.board("quiet", &[REPO]).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/quiet",
            Some(json!({ "autopilot": false, "verdict_judges": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.task_with(
        WORKER,
        json!({ "board": "quiet", "title": "Muted proposal", "body": "Proposal: skip me" }),
    )
    .await;
    let (s, resp) = claim_as(&t, &tok_a, default_claim_body("mac-pro", 4, &[REPO])).await;
    assert_eq!(s, 200);
    assert!(resp["claimed"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn taints_isolation_requires_and_prefer_no_schedule_penalty() {
    let t = T::new();
    let control_tok = create_device(&t, "control-host").await;
    let svc_tok = create_device(&t, "service-host").await;
    let air_tok = create_device(&t, "mac-air").await;
    let pro_tok = create_device(&t, "mac-pro").await;

    // Configure 3-plane isolation + PreferNoSchedule soft taint on mac-air.
    for (name, patch) in [
        (
            "control-host",
            json!({
                "role": "control",
                "taints": [{ "key": "role", "value": "control", "effect": "no_schedule" }]
            }),
        ),
        ("service-host", json!({ "role": "service_host" })),
        (
            "mac-air",
            json!({
                "role": "runner",
                "taints": [{ "key": "weight", "value": "heavy", "effect": "prefer_no_schedule" }]
            }),
        ),
        ("mac-pro", json!({ "role": "runner", "preference": 20 })),
    ] {
        let (s, v) = t
            .as_user("PATCH", &format!("/v1/admin/devices/{name}"), Some(patch))
            .await;
        assert_eq!(s.as_u16(), 200, "{name}: {v}");
    }

    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "factory", &[REPO], 4).await;

    let normal_id = t.task(WORKER, "factory", "Normal coding task").await;

    // Neither control-host nor service-host receives untolerated coding tasks!
    for (name, tok) in [("control-host", &control_tok), ("service-host", &svc_tok)] {
        let (s, resp) = claim_as(&t, tok, default_claim_body(name, 8, &[REPO])).await;
        assert_eq!(s, 200, "{resp}");
        assert!(
            resp["claimed"].as_array().unwrap().is_empty(),
            "{name} must never claim untolerated work"
        );
        assert_eq!(resp["holds_summary"][0]["reason"], "taint");
    }

    // A task explicitly tolerating `role=control:NoSchedule` CAN run on control-host.
    let infra_id = t
        .task_with(
            WORKER,
            json!({
                "board": "factory",
                "title": "Control plane health check",
                "tolerations": [{ "key": "role", "value": "control", "effect": "no_schedule" }]
            }),
        )
        .await;
    let (s, resp) = claim_as(
        &t,
        &control_tok,
        default_claim_body("control-host", 4, &[REPO]),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(resp["claimed"][0]["task_id"], infra_id);

    // Claim the normal task out of the way so we can test `requires` and `PreferNoSchedule`.
    let (s, resp) = claim_as(&t, &pro_tok, default_claim_body("mac-pro", 4, &[REPO])).await;
    assert_eq!(s, 200);
    assert_eq!(resp["claimed"][0]["task_id"], normal_id);

    // Hard capability predicate: `requires: ["os:macos", "tool:xcode"]`.
    let xcode_id = t
        .task_with(
            WORKER,
            json!({
                "board": "factory",
                "title": "Build iOS app",
                "requires": ["os:macos", "tool:xcode"]
            }),
        )
        .await;
    let (s, resp) = claim_as(
        &t,
        &air_tok,
        json!({
            "device": "mac-air",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:linux", "git:cloneable"],
            "repos": [REPO]
        }),
    )
    .await;
    assert_eq!(s, 200);
    assert!(resp["claimed"].as_array().unwrap().is_empty());
    assert_eq!(resp["holds_summary"][0]["reason"], "requires");

    let (s, resp) = claim_as(
        &t,
        &pro_tok,
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos", "tool:xcode", "git:cloneable"],
            "repos": [REPO]
        }),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(resp["claimed"][0]["task_id"], xcode_id);

    // Soft taint `weight=heavy:PreferNoSchedule` on `mac-air`: on a fresh board/repo with both
    // a heavy (4u) and standard (2u) p2 task, `mac-air` penalizes the heavy task (-10.0 in
    // device_pref) and picks the standard task first!
    let soft_repo = "github.com/example/soft-taint";
    autopilot_board(&t, "soft-taint", &[soft_repo], 4).await;
    let heavy_id = t
        .task_with(
            WORKER,
            json!({ "board": "soft-taint", "title": "Heavy build", "weight": "heavy" }),
        )
        .await;
    t.advance(TimeDelta::seconds(5));
    let std_id = t
        .task_with(
            WORKER,
            json!({ "board": "soft-taint", "title": "Standard fix", "weight": "standard" }),
        )
        .await;
    let (s, resp) = claim_as(
        &t,
        &air_tok,
        default_claim_body("mac-air", 8, &[REPO, soft_repo]),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(
        resp["claimed"][0]["task_id"], std_id,
        "mac-air should prefer standard over heavy due to PreferNoSchedule"
    );
    // Next claim on `mac-air` still falls back to heavy (soft taint), showing the -10 penalty.
    let (s, resp) = claim_as(
        &t,
        &air_tok,
        default_claim_body("mac-air", 8, &[REPO, soft_repo]),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], heavy_id);
    assert!(
        resp["claimed"][0]["score_breakdown"]["device_pref"]
            .as_f64()
            .unwrap()
            <= -10.0,
        "expected PreferNoSchedule penalty in device_pref: {}",
        resp["claimed"][0]["score_breakdown"]
    );
}

#[tokio::test]
async fn conflict_keys_serialize_merges_per_repo_and_release_on_terminal_transition() {
    let t = T::new();
    let tok_a = create_device(&t, "mac-a").await;
    let tok_b = create_device(&t, "mac-b").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "factory", &[REPO], 2).await;

    let task1 = make_reviewed_task(
        &t,
        "factory",
        "PR merge 1",
        Some("review: pass. LGTM\npr: https://github.com/example/app/pull/101"),
    )
    .await;
    t.advance(TimeDelta::seconds(5));
    let task2 = make_reviewed_task(
        &t,
        "factory",
        "No-PR task 2",
        Some("review: pass. Verified docs.\npr: none"),
    )
    .await;

    // Device A claims merge for task 1, acquiring `repo:<repo>:merge` (max=1).
    let (s, r1) = claim_as(&t, &tok_a, default_claim_body("mac-a", 4, &[REPO])).await;
    assert_eq!(s, 200, "{r1}");
    assert_eq!(r1["claimed"].as_array().unwrap().len(), 1);
    let c1 = &r1["claimed"][0];
    assert_eq!(c1["run"]["kind"], "merge");
    assert_eq!(c1["run"]["runner"], "deterministic");
    assert_eq!(c1["run"]["cost_units"], 1);
    assert_eq!(c1["task_id"], task1);
    let run1_id = c1["run"]["id"].as_str().unwrap().to_owned();
    let merge_key = format!("repo:{REPO}:merge");
    assert_eq!(c1["conflict_keys"], json!([{ "key": merge_key, "max": 1 }]));

    // Device B calls claim -> task 2 is held by `conflict_key` (`repo:<repo>:merge` 1/1)!
    let (s, r2) = claim_as(&t, &tok_b, default_claim_body("mac-b", 4, &[REPO])).await;
    assert_eq!(s, 200, "{r2}");
    assert!(r2["claimed"].as_array().unwrap().is_empty());
    assert_eq!(r2["holds_summary"][0]["reason"], "conflict_key");

    // Device A runs and finishes Run 1 -> lock releases immediately -> Device B claims task 2!
    let (s, _) = send_as(
        &t,
        &tok_a,
        "PATCH",
        &format!("/v1/runs/{run1_id}"),
        None,
        Some(json!({ "state": "running" })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok_a,
        "PATCH",
        &format!("/v1/runs/{run1_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(s, 200);

    // Close task1 so it's no longer in review.
    let (s, _) = t.done(WORKER, &task1, check(0)).await;
    assert_eq!(s.as_u16(), 200);

    let (s, r3) = claim_as(&t, &tok_b, default_claim_body("mac-b", 4, &[REPO])).await;
    assert_eq!(s, 200, "{r3}");
    assert_eq!(r3["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(r3["claimed"][0]["run"]["kind"], "merge");
    assert_eq!(
        r3["claimed"][0]["task_id"], task2,
        "pr: none reviewed task is claimed as merge once lock releases"
    );
}

#[tokio::test]
async fn admission_parallel_tasks_caps_workers_only_and_zero_llm_bypasses_over_quota() {
    let t = T::new();
    let tok_a = create_device(&t, "mac-a").await;
    let tok_b = create_device(&t, "mac-b").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(ASKER, Some(REPO), None).await;
    autopilot_board(&t, "factory", &[REPO], 1).await;

    // Create two ready workers, one task needing review, one task needing merge, one proposal.
    let w1 = t.task(WORKER, "factory", "Worker 1").await;
    let w2 = t.task(WORKER, "factory", "Worker 2").await;
    let rev_task = make_reviewed_task(&t, "factory", "Needs review", None).await;
    let merge_task = make_reviewed_task(
        &t,
        "factory",
        "Needs merge",
        Some("review: pass. Ship it\npr: none"),
    )
    .await;
    // Fast-lane P1 proposal exercises immediate Verdict admission alongside review while
    // workers are capped at parallel_tasks=1.
    let _prop = t
        .task_with(
            WORKER,
            json!({
                "board": "factory",
                "title": "Prop 1",
                "body": "Proposal: add metric",
                "priority": "p1"
            }),
        )
        .await;
    // Advance past the 90s single-item verdict debounce window.
    t.advance(TimeDelta::seconds(91));

    // 1. Claim worker 1 explicitly (supported_kinds: ["worker"]) -> fills parallel_tasks=1.
    let (s, r) = claim_as(
        &t,
        &tok_a,
        json!({
            "device": "mac-a",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["worker"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["task_id"], w1);
    let w1_run_id = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // Worker 2 is held by `parallel_tasks` because unclaimed leased worker 1 counts!
    let (s, r) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["worker"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert!(r["claimed"].as_array().unwrap().is_empty());
    assert_eq!(r["holds_summary"][0]["reason"], "parallel_tasks");

    // Meanwhile review, merge, and verdict are NOT blocked by parallel_tasks!
    let (s, r) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["review", "verdict"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let kinds: Vec<&str> = r["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["run"]["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["review", "verdict"]);
    assert_eq!(r["claimed"][0]["task_id"], rev_task);

    // Union check: raise parallel_tasks to 2, have WORKER claim w1 (so w1 is BOTH `doing`
    // AND has an active `leased` worker run). Union count is 1 (not 2!), so w2 IS admitted!
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "parallel_tasks": 2 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{w1_run_id}"),
            None,
            Some(json!({ "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &w1).await.0, 200);

    // 2. Now put `("anthropic", "default")` over usage_stop_at (95% >= 90%).
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "usage_stop_at": 90 })),
    )
    .await;
    let now = t.state.now();
    t.ok(
        "PUT",
        "/v1/usage/anthropic/default",
        None,
        Some(json!({
            "five_hour": { "percent": 95.0, "resets_at": super::iso(now + TimeDelta::hours(2)) },
            "read_at": super::iso(now),
        })),
    )
    .await;
    // Also report `("antigravity", "default")` at 20% (healthy).
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 20.0, "resets_at": super::iso(now + TimeDelta::hours(2)) },
            "read_at": super::iso(now),
        })),
    )
    .await;

    // LLM worker on default `anthropic:default` bucket is HELD by `quota`!
    let (s, r) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert!(r["claimed"].as_array().unwrap().is_empty());
    assert_eq!(r["holds_summary"][0]["reason"], "quota");

    // Zero-LLM `merge` AND `housekeeping` BYPASS the over-quota `anthropic:default` bucket!
    let ask_task = t.task(ASKER, "factory", "Gone asker task").await;
    assert_eq!(t.claim(ASKER, &ask_task).await.0, 200);
    assert_eq!(
        t.patch(
            ASKER,
            &ask_task,
            json!({ "status": "blocked", "blocked_reason": "waiting on user" })
        )
        .await
        .0,
        200
    );
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(ASKER),
            Some(json!({
                "agent": ASKER,
                "board": "factory",
                "task": ask_task,
                "kind": "decision",
                "question": "Which option?",
                "options": ["A", "B"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "A" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    // Mark ASKER ended -> gone!
    t.ok(
        "POST",
        &format!("/v1/agents/{ASKER}/state"),
        Some(ASKER),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;

    let (s, r) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let claimed = r["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        2,
        "both merge and housekeeping bypass LLM quota"
    );
    assert_eq!(claimed[0]["run"]["kind"], "merge");
    assert_eq!(claimed[0]["task_id"], merge_task);
    assert_eq!(claimed[1]["run"]["kind"], "housekeeping");
    assert_eq!(
        claimed[1]["housekeeping_action"]["action"],
        "answer_gone_asker"
    );
    assert_eq!(claimed[1]["housekeeping_action"]["ask_id"], ask_id);
    assert_eq!(claimed[1]["housekeeping_action"]["task_id"], ask_task);

    // Device using healthy `antigravity:default` quota bucket CAN claim w2 (also verifying
    // union count for w1 was 1 < parallel_tasks=2)!
    let (s, r) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "quota_bucket": { "provider": "antigravity", "account": "default" },
            "supported_kinds": ["worker"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["task_id"], w2);
}

#[tokio::test]
async fn multifactor_scoring_kind_priority_rank_age_fair_share_locality_and_backfill() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;

    let repo_a = "github.com/example/repo-a";
    let repo_b = "github.com/example/repo-b";
    autopilot_board(&t, "alpha", &[repo_a], 4).await;
    autopilot_board(&t, "beta", &[repo_b], 4).await;

    // 1. Priority & rank ordering: p1 unranked > p2 rank=1 > p2 rank=2 > p2 unranked > p3.
    let p3 = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "P3", "priority": "p3" }),
        )
        .await;
    let p2_unranked = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "P2 unranked", "priority": "p2" }),
        )
        .await;
    let p2_r2 = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "P2 rank 2", "priority": "p2" }),
        )
        .await;
    let p2_r1 = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "P2 rank 1", "priority": "p2" }),
        )
        .await;
    let p1 = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "P1 unranked", "priority": "p1" }),
        )
        .await;
    t.ok(
        "POST",
        "/v1/boards/alpha/rank",
        Some(WORKER),
        Some(json!({ "agent": WORKER, "tasks": [p2_r1, p2_r2] })),
    )
    .await;

    // Claim 4 at once (max_claims=4) with plenty of capacity to observe exact ranking!
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 16,
            "runners": ["acp"],
            "repos": [repo_a],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    let order: Vec<&str> = resp["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        order,
        [
            p1.as_str(),
            p2_r1.as_str(),
            p2_r2.as_str(),
            p2_unranked.as_str()
        ]
    );
    // Remaining task is p3.
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/alpha",
            Some(json!({ "parallel_tasks": 4 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    // Cancel the 4 runs so alpha is clean for fair-share test (note: runs remain in 24h
    // history so alpha has consumed 8 units in the rolling 24h window!).
    for c in resp["claimed"].as_array().unwrap() {
        let rid = c["run"]["id"].as_str().unwrap();
        let (s, _) = send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rid}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await;
        assert_eq!(s, 200);
    }
    // Drop p1..p3 so we start fresh on alpha & beta.
    for id in [&p1, &p2_r1, &p2_r2, &p2_unranked, &p3] {
        assert_eq!(
            t.patch(WORKER, id, json!({ "status": "dropped" })).await.0,
            200
        );
    }

    // 2. Fair-share + anti-starvation age: alpha consumed 8 units in last 24h, beta consumed 0.
    //    Equal-priority tasks on alpha and beta -> starved beta wins via fair_share!
    let alpha_t = t.task(WORKER, "alpha", "Alpha fresh").await;
    let beta_t = t.task(WORKER, "beta", "Beta starved").await;
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [repo_a, repo_b],
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], beta_t);
    assert_eq!(resp["claimed"][0]["score_breakdown"]["fair_share"], 0.0);

    // 3. Anti-starvation age: create old task on beta, advance clock 12h, create new task on
    //    beta -> old task has strictly higher age score and wins!
    let old_t = t.task(WORKER, "beta", "Old waiting task").await;
    t.advance(TimeDelta::hours(12));
    let _new_t = t.task(WORKER, "beta", "Fresh task").await;
    // Cancel alpha_t out of the way.
    assert_eq!(
        t.patch(WORKER, &alpha_t, json!({ "status": "dropped" }))
            .await
            .0,
        200
    );
    let (s, resp) = claim_as(&t, &tok, default_claim_body("mac-pro", 4, &[repo_b])).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], old_t);
    let age = resp["claimed"][0]["score_breakdown"]["age"]
        .as_f64()
        .unwrap();
    assert!(
        age > 3.0 && age <= 8.0,
        "expected capped age boost (<= 8.0) after 12h: {}",
        resp["claimed"][0]["score_breakdown"]
    );

    // 4. Warm-repo locality: create two equal boards/tasks (gamma warm vs delta cold with
    //    git:cloneable + git-clone-on-demand-v1) -> device with gamma warm prefers gamma and
    //    gets locality > 0!
    let repo_g = "github.com/example/gamma";
    let repo_d = "github.com/example/delta";
    autopilot_board(&t, "gamma", &[repo_g], 2).await;
    autopilot_board(&t, "delta", &[repo_d], 2).await;
    let delta_t = t.task(WORKER, "delta", "Delta cold").await;
    let gamma_t = t.task(WORKER, "gamma", "Gamma warm").await;
    let (s, v) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-pro/heartbeat",
        None,
        Some(json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": 8, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": 8,
            "capabilities": ["git:cloneable"],
            "runners": ["acp", "deterministic"],
            "repos": [repo_g],
            "protocol_features": ["v1-json", "git-clone-on-demand-v1"],
        })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    // Drop beta's remaining task so only gamma and delta compete.
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 2,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [repo_g],
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], gamma_t);
    assert!(
        resp["claimed"][0]["score_breakdown"]["locality"]
            .as_f64()
            .unwrap()
            >= 8.0,
        "expected warm-repo locality bonus: {}",
        resp["claimed"][0]["score_breakdown"]
    );
    assert_ne!(gamma_t, delta_t);

    // 5. Light-job Backfill: on a fresh board `bf`, create a p1 heavy (4u) worker, a p2
    //    standard (2u) worker, and a p2 light (1u) worker. Request with free_units = 2 ->
    //    heavy p1 is blocked by capacity, so light (1u) gets the backfill bonus and wins!
    let repo_bf = "github.com/example/bf";
    autopilot_board(&t, "bf", &[repo_bf], 4).await;
    let _heavy_p1 = t
        .task_with(
            WORKER,
            json!({ "board": "bf", "title": "Heavy P1", "priority": "p1", "weight": "heavy" }),
        )
        .await;
    let _std_p2 = t
        .task_with(
            WORKER,
            json!({ "board": "bf", "title": "Std P2", "priority": "p2", "weight": "standard" }),
        )
        .await;
    let light_p2 = t
        .task_with(
            WORKER,
            json!({ "board": "bf", "title": "Light P2", "priority": "p2", "weight": "light" }),
        )
        .await;
    // Claim with repos=[repo_bf] and NO git:cloneable so only `bf` candidates match.
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 2,
            "runners": ["acp"],
            "capabilities": [],
            "repos": [repo_bf],
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], light_p2);
    assert!(
        resp["claimed"][0]["score_breakdown"]["backfill"]
            .as_f64()
            .unwrap()
            > 0.0,
        "expected backfill bonus when heavy p1 couldn't fit: {}",
        resp["claimed"][0]["score_breakdown"]
    );
    assert!(
        resp["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "capacity"),
        "expected capacity hold for heavy p1: {}",
        resp["holds_summary"]
    );
}

#[tokio::test]
async fn unified_kinds_triage_goal_housekeeping_away_owner_and_queued_command() {
    let t = T::new();
    let tok = create_device(&t, "runner-1").await;
    t.register(WORKER, Some(REPO), None).await;

    // 1. Feedback triage on `board-feedback` when autopilot is on.
    t.ok(
        "POST",
        "/v1/feedback",
        Some(WORKER),
        Some(json!({ "about": "board", "text": "Slow command\ndetails" })),
    )
    .await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    // Advance past the 90s single-item triage debounce window.
    t.advance(TimeDelta::seconds(91));
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-1",
            "free_units": 4,
            "runners": ["acp"],
            "supported_kinds": ["triage"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "triage");
    assert_eq!(resp["claimed"][0]["board"], "board-feedback");
    assert_eq!(resp["claimed"][0]["tasks"].as_array().unwrap().len(), 1);

    // 2. Goal review on an active autopilot board with a goal, a done task, and nothing active.
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({
            "slug": "goal-board",
            "title": "Goal Board",
            "goal": "Ship v1 cleanly",
            "autopilot": true,
            "repos": [REPO]
        })),
    )
    .await;
    let done_t = t.task(WORKER, "goal-board", "Finish milestone").await;
    assert_eq!(t.claim(WORKER, &done_t).await.0, 200);
    assert_eq!(t.done(WORKER, &done_t, check(0)).await.0.as_u16(), 200);

    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-1",
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["goal"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "goal");
    assert_eq!(resp["claimed"][0]["board"], "goal-board");
    let goal_run_id = resp["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    // Complete goal run; no second goal review until another task_done happens.
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{goal_run_id}"),
        None,
        Some(json!({ "state": "running" })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{goal_run_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-1",
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["goal"]
        }),
    )
    .await;
    assert_eq!(s, 200);
    assert!(resp["claimed"].as_array().unwrap().is_empty());

    // 3. Housekeeping ReleaseAwayOwner: doing task past repeat `idle_doing` + 5m grace.
    autopilot_board(&t, "hk", &[REPO], 2).await;
    let away_task = t.task(WORKER, "hk", "Abandoned doing task").await;
    assert_eq!(t.claim(WORKER, &away_task).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "idle", "paused_until": null })),
    )
    .await;
    // First idle notice at +30m, second (repeat) at +60m.
    t.advance(TimeDelta::minutes(31));
    t.state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            crate::ops::tasks::announce_idle_doing,
        )
        .unwrap();
    t.advance(TimeDelta::minutes(30));
    t.state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            crate::ops::tasks::announce_idle_doing,
        )
        .unwrap();
    // Before 5m grace: not claimable yet.
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-1",
            "free_units": 4,
            "runners": ["deterministic"],
            "supported_kinds": ["housekeeping"]
        }),
    )
    .await;
    assert_eq!(s, 200);
    assert!(resp["claimed"].as_array().unwrap().is_empty());
    // After 5m grace: claimed as `ReleaseAwayOwner`!
    t.advance(TimeDelta::minutes(6));
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-1",
            "free_units": 4,
            "runners": ["deterministic"],
            "supported_kinds": ["housekeeping"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "housekeeping");
    assert_eq!(
        resp["claimed"][0]["housekeeping_action"]["action"],
        "release_away_owner"
    );
    assert_eq!(
        resp["claimed"][0]["housekeeping_action"]["task_id"],
        away_task
    );
    assert_eq!(resp["claimed"][0]["housekeeping_action"]["owner"], WORKER);

    // 4. Explicitly queued `command` run transitions `queued -> leased` on claim.
    let queued = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "hk",
                "kind": "command",
                "device": "mac",
                "runner": "deterministic",
                "state": "queued",
                "title": "Run backup verification",
                "cost_units": 1
            })),
        )
        .await;
    let qid = queued["id"].as_str().unwrap().to_owned();
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-1",
            "free_units": 4,
            "runners": ["deterministic"],
            "supported_kinds": ["command"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["id"], qid);
    assert_eq!(resp["claimed"][0]["run"]["state"], "leased");
    assert_eq!(resp["claimed"][0]["run"]["device"], "runner-1");
}

#[tokio::test]
async fn sweeper_lease_expiry_and_sticky_wake_delivery_ack_and_fallback() {
    let t = T::new();
    let tok_a = create_device(&t, "mac-a").await;
    let tok_b = create_device(&t, "mac-b").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "factory", &[REPO], 2).await;

    // Heartbeat both devices so `mac-a` has a recorded `heartbeat_at`.
    for (name, tok) in [("mac-a", &tok_a), ("mac-b", &tok_b)] {
        let (s, _) = send_as(
            &t,
            tok,
            "PUT",
            &format!("/v1/devices/{name}/heartbeat"),
            None,
            Some(json!({ "os": "macos", "runners": ["acp", "deterministic"], "repos": [REPO] })),
        )
        .await;
        assert_eq!(s, 200);
    }

    // 1. 3m lease expiry -> orphaned releases conflict_locks & lets awake `mac-b` claim recovery!
    let task1 = t.task(WORKER, "factory", "Recoverable task").await;
    let (s, r1) = claim_as(&t, &tok_a, default_claim_body("mac-a", 4, &[REPO])).await;
    assert_eq!(s, 200, "{r1}");
    let run1_id = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    // Transition run1 to running & attach WORKER.
    let (s, _) = send_as(
        &t,
        &tok_a,
        "PATCH",
        &format!("/v1/runs/{run1_id}"),
        None,
        Some(json!({
            "state": "running",
            "agent_id": WORKER,
            "worktree_branch": "task/factory-1"
        })),
    )
    .await;
    assert_eq!(s, 200);

    // Create and answer an ask by WORKER -> routes a sticky wake to `mac-a`!
    let ask1 = t
        .ok(
            "POST",
            "/v1/asks",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "board": "factory",
                "task": task1,
                "kind": "decision",
                "question": "Proceed?",
                "options": ["yes", "no"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask1}/answer"),
            Some(json!({ "answer": "yes" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // Device `mac-b` cannot read `mac-a`'s wakes (403 forbidden).
    let (s, v) = send_as(&t, &tok_b, "GET", "/v1/devices/mac-a/wakes", None, None).await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    // Device `mac-a` lists its pending wake, then acknowledges it.
    let (s, wakes) = send_as(&t, &tok_a, "GET", "/v1/devices/mac-a/wakes", None, None).await;
    assert_eq!(s, 200, "{wakes}");
    let list = wakes.as_array().unwrap();
    assert_eq!(list.len(), 1);
    let wake1_id = list[0]["id"].as_i64().unwrap();
    assert_eq!(list[0]["kind"], "answered");
    assert_eq!(list[0]["run_id"], run1_id);

    // Device `mac-b` cannot ack `mac-a`'s wake (403 forbidden).
    let (s, v) = send_as(
        &t,
        &tok_b,
        "POST",
        &format!("/v1/wakes/{wake1_id}/ack"),
        None,
        None,
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    // Device `mac-a` acks wake 1 (and ack is idempotent).
    let (s, acked) = send_as(
        &t,
        &tok_a,
        "POST",
        &format!("/v1/wakes/{wake1_id}/ack"),
        None,
        None,
    )
    .await;
    assert_eq!(s, 200, "{acked}");
    assert!(acked["delivered_at"].is_string());
    let (s, wakes_after) = send_as(&t, &tok_a, "GET", "/v1/devices/mac-a/wakes", None, None).await;
    assert_eq!(s, 200);
    assert!(wakes_after.as_array().unwrap().is_empty());

    // Now create a second ask + answer so there is a pending wake when `mac-a`'s 3m lease expires.
    let ask2 = t
        .ok(
            "POST",
            "/v1/asks",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "board": "factory",
                "task": task1,
                "kind": "decision",
                "question": "Second question?",
                "options": ["ok"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask2}/answer"),
            Some(json!({ "answer": "ok" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // Advance 181s (past 3m lease TTL) -> sweeper orphans run1, releases conflict_locks,
    // expires the pending sticky wake, and lets `mac-b` claim recovery immediately!
    t.advance(TimeDelta::seconds(181));
    assert_eq!(t.sweep_runs(), 1);
    assert_eq!(t.count("SELECT COUNT(*) FROM conflict_locks"), 0);
    let (s, wakes_mac_a) = send_as(&t, &tok_a, "GET", "/v1/devices/mac-a/wakes", None, None).await;
    assert_eq!(s, 200);
    assert!(
        wakes_mac_a.as_array().unwrap().is_empty(),
        "expired sticky wake must no longer be returned"
    );

    // `mac-b` immediately claims recovery for task1!
    let (s, r2) = claim_as(&t, &tok_b, default_claim_body("mac-b", 4, &[REPO])).await;
    assert_eq!(s, 200, "{r2}");
    assert_eq!(r2["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(r2["claimed"][0]["task_id"], task1);
    let run2_id = r2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 2. Sticky grace fallback (10m) on `waiting_external` run with a long (1h) lease when
    //    `mac-b`'s heartbeat goes stale!
    let (s, _) = send_as(
        &t,
        &tok_b,
        "PUT",
        "/v1/devices/mac-b/heartbeat",
        None,
        Some(json!({ "os": "macos", "runners": ["acp"], "repos": [REPO] })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok_b,
        "PATCH",
        &format!("/v1/runs/{run2_id}"),
        None,
        Some(json!({
            "state": "running",
            "agent_id": WORKER,
            "lease_ttl_secs": 3600
        })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok_b,
        "PATCH",
        &format!("/v1/runs/{run2_id}"),
        None,
        Some(json!({ "state": "waiting_external" })),
    )
    .await;
    assert_eq!(s, 200);

    // Enqueue a sticky wake on `mac-b`.
    let ask3 = t
        .ok(
            "POST",
            "/v1/asks",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "board": "factory",
                "task": task1,
                "kind": "decision",
                "question": "Third question?",
                "options": ["go"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask3}/answer"),
            Some(json!({ "answer": "go" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // At +9m59s: still within 10m sticky_grace_secs -> not swept.
    t.advance(TimeDelta::seconds(599));
    assert_eq!(t.sweep_runs(), 0);

    // At +10m01s: `mac-b` heartbeat is stale past sticky_grace_secs -> run2 orphaned with
    // `device_stale_sticky_fallback` Trail Rule event, wake expired, and `mac-a` can claim!
    t.advance(TimeDelta::seconds(2));
    assert_eq!(t.sweep_runs(), 1);
    let run2_after = t
        .ok("GET", &format!("/v1/runs/{run2_id}"), None, None)
        .await;
    assert_eq!(run2_after["state"], "orphaned");
    assert_eq!(t.count("SELECT COUNT(*) FROM conflict_locks"), 0);

    let events = t
        .ok(
            "GET",
            "/v1/events?board=factory&since=0&limit=100",
            None,
            None,
        )
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let fallback_ev = events
        .iter()
        .find(|e| {
            e["type"] == "run_orphaned"
                && e["payload"]["run_id"] == run2_id
                && e["payload"]["cause"] == "device_stale_sticky_fallback"
        })
        .expect("expected device_stale_sticky_fallback Trail Rule event");
    assert_eq!(fallback_ev["payload"]["device"], "mac-b");
    assert!(
        !fallback_ev["payload"]["expired_wakes"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let (s, r3) = claim_as(&t, &tok_a, default_claim_body("mac-a", 4, &[REPO])).await;
    assert_eq!(s, 200, "{r3}");
    assert_eq!(r3["claimed"][0]["task_id"], task1);
}

#[tokio::test]
async fn kind_priority_drains_wip_before_workers_and_pace_limit_zero_holds_llm_only() {
    let t = T::new();
    let tok = create_device(&t, "runner-a").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(ASKER, Some(REPO), None).await;
    autopilot_board(&t, "wip", &[REPO], 2).await;

    // Create one ready p1 worker, one pending proposal (verdict), one task needing review,
    // and one task with standing review: pass (merge) -> merge > review > verdict > worker!
    let _worker_t = t
        .task_with(
            WORKER,
            json!({ "board": "wip", "title": "New P1 work", "priority": "p1" }),
        )
        .await;
    // Fast-lane P1 proposal exercises immediate Verdict ordering (merge > review > verdict > worker).
    let _prop_t = t
        .task_with(
            WORKER,
            json!({
                "board": "wip",
                "title": "Prop",
                "body": "Proposal: cleanup",
                "priority": "p1"
            }),
        )
        .await;
    // Advance past the 90s single-item verdict debounce window.
    t.advance(TimeDelta::seconds(91));
    let _rev_t = make_reviewed_task(&t, "wip", "Awaiting review", None).await;
    let _merge_t = make_reviewed_task(
        &t,
        "wip",
        "Passed review",
        Some("review: pass. Ready.\npr: none"),
    )
    .await;

    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 12,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    let kinds: Vec<&str> = resp["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["run"]["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["merge", "review", "verdict", "worker"]);

    // Weekly pace hard line (pace_limit == 0) holds LLM runs with `quota` while allowing
    // zero-LLM merge runs!
    autopilot_board(&t, "paced", &[REPO], 2).await;
    let _paced_worker = t.task(WORKER, "paced", "Paced worker").await;
    let paced_merge = make_reviewed_task(
        &t,
        "paced",
        "Paced merge",
        Some("review: pass. Clean.\npr: none"),
    )
    .await;
    // Free the repo merge lock from wip's merge run first.
    let wip_merge_run = resp["claimed"][0]["run"]["id"].as_str().unwrap();
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{wip_merge_run}"),
        None,
        Some(json!({ "state": "cancelled" })),
    )
    .await;
    assert_eq!(s, 200);

    // Set reserve=10% and report seven_day=92% (past hard line 90%, below board stop 90? Set
    // board usage_stop_at=99 so ONLY pace_limit == 0 triggers!).
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/paced",
            Some(json!({ "usage_stop_at": 99 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, _) = t
        .as_user(
            "PUT",
            "/v1/usage/anthropic/default/reserve",
            Some(json!({ "reserve": 10.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let now = t.state.now();
    t.ok(
        "PUT",
        "/v1/usage/anthropic/default",
        None,
        Some(json!({
            "seven_day": { "percent": 92.0, "resets_at": super::iso(now + TimeDelta::days(3)) },
            "read_at": super::iso(now),
        })),
    )
    .await;

    // LLM worker is held by `quota` (pace_limit == 0), while zero-LLM merge is claimed!
    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(r["claimed"][0]["run"]["kind"], "merge");
    assert_eq!(r["claimed"][0]["task_id"], paced_merge);
    assert!(
        r["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "quota"),
        "expected quota hold for paced worker: {}",
        r["holds_summary"]
    );
}

#[tokio::test]
async fn diff_review_edge_cases_wakes_auth_goal_retry_spells_locks_and_cross_device_command() {
    let t = T::new();
    let tok_a = create_device(&t, "mac-a").await;
    let tok_b = create_device(&t, "mac-b").await;
    let tok_never_hb = create_device(&t, "mac-silent").await;
    // Give mac-a and mac-b fresh heartbeats; leave mac-silent without any heartbeat.
    for (dev, tok) in [("mac-a", &tok_a), ("mac-b", &tok_b)] {
        let (s, _) = send_as(
            &t,
            tok,
            "PUT",
            &format!("/v1/devices/{dev}/heartbeat"),
            None,
            Some(json!({ "runners": ["acp", "deterministic"], "repos": [REPO] })),
        )
        .await;
        assert_eq!(s, 200);
    }

    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(ASKER, Some(REPO), None).await;
    autopilot_board(&t, "edge", &[REPO], 2).await;

    // 1. Live managed run + pending sticky wake protects against premature AnswerGoneAsker,
    //    worker agents cannot read/ack device wakes (403), and terminal run update expires wakes.
    let ask_task = t.task(ASKER, "edge", "Waiting external ask").await;
    assert_eq!(t.claim(ASKER, &ask_task).await.0, 200);
    assert_eq!(
        t.patch(
            ASKER,
            &ask_task,
            json!({ "status": "blocked", "blocked_reason": "need decision" })
        )
        .await
        .0,
        200
    );
    let (s, run_v) = send_as(
        &t,
        &tok_a,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "edge",
            "task_id": ask_task,
            "kind": "worker",
            "origin": "managed",
            "device": "mac-a",
            "runner": "acp",
            "agent_id": ASKER,
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{run_v}");
    let run_id = run_v["id"].as_str().unwrap().to_owned();
    let (s, _) = send_as(
        &t,
        &tok_a,
        "PATCH",
        &format!("/v1/runs/{run_id}"),
        None,
        Some(json!({ "state": "waiting_external", "lease_ttl_secs": 3600 })),
    )
    .await;
    assert_eq!(s, 200);
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(ASKER),
            Some(json!({
                "agent": ASKER,
                "board": "edge",
                "task": ask_task,
                "kind": "decision",
                "question": "Pick one",
                "options": ["A", "B"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    // Mark ASKER turn ended (simulating turn finishing while run stays in waiting_external).
    t.ok(
        "POST",
        &format!("/v1/agents/{ASKER}/state"),
        Some(ASKER),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "A" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // Ordinary worker agent on mac-a is forbidden from reading or acking mac-a's wakes!
    let (s, wakes) = send_as(
        &t,
        &tok_a,
        "GET",
        "/v1/devices/mac-a/wakes",
        Some(WORKER),
        None,
    )
    .await;
    assert_eq!(s, 403, "worker must not read device wakes: {wakes}");
    let (s, wakes) = send_as(&t, &tok_a, "GET", "/v1/devices/mac-a/wakes", None, None).await;
    assert_eq!(s, 200, "{wakes}");
    let wake_id = wakes[0]["id"].as_i64().unwrap();
    let (s, ack_err) = send_as(
        &t,
        &tok_a,
        "POST",
        &format!("/v1/wakes/{wake_id}/ack"),
        Some(WORKER),
        None,
    )
    .await;
    assert_eq!(s, 403, "worker must not ack device wakes: {ack_err}");

    // Another device cannot hijack AnswerGoneAsker while mac-a's managed run is live!
    let (s, resp) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 4,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["housekeeping"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "live waiting_external run must suppress AnswerGoneAsker: {resp}"
    );

    // Cancelling the run immediately expires its pending sticky wake (visible immediately
    // without waiting for sweep_expired).
    let (s, _) = send_as(
        &t,
        &tok_a,
        "PATCH",
        &format!("/v1/runs/{run_id}"),
        None,
        Some(json!({ "state": "cancelled" })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, wakes) = send_as(&t, &tok_a, "GET", "/v1/devices/mac-a/wakes", None, None).await;
    assert_eq!(s, 200);
    assert!(
        wakes.as_array().unwrap().is_empty(),
        "terminal run transition must expire pending wakes immediately: {wakes}"
    );

    // 2. Two gone-asker answered asks on the SAME task: max_claims=4 leases at most ONE
    //    housekeeping run for that task in a single dispatch call.
    let ask_id_2 = t
        .ok(
            "POST",
            "/v1/asks",
            Some(ASKER),
            Some(json!({
                "agent": ASKER,
                "board": "edge",
                "task": ask_task,
                "kind": "decision",
                "question": "Pick second",
                "options": ["C", "D"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id_2}/answer"),
            Some(json!({ "answer": "C" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    // Creating ask_id_2 touched ASKER; mark ASKER ended again so both answered asks are orphaned.
    t.ok(
        "POST",
        &format!("/v1/agents/{ASKER}/state"),
        Some(ASKER),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;
    let (s, resp) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["housekeeping"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(
        resp["claimed"].as_array().unwrap().len(),
        1,
        "must not lease two concurrent housekeeping runs for the same task: {resp}"
    );

    // 3. Quota-paused waiting_external run is preserved past sticky_grace_secs while a
    //    never-heartbeated device's waiting_external run IS orphaned.
    let paused_agent = "t3:paused-quota";
    t.register(paused_agent, Some(REPO), None).await;
    let reset_at = t.state.now() + TimeDelta::hours(2);
    t.ok(
        "POST",
        &format!("/v1/agents/{paused_agent}/state"),
        Some(paused_agent),
        Some(json!({ "state": "paused", "paused_until": super::iso(reset_at) })),
    )
    .await;
    let (s, paused_run) = send_as(
        &t,
        &tok_a,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "edge",
            "kind": "worker",
            "origin": "managed",
            "device": "mac-a",
            "runner": "acp",
            "agent_id": paused_agent,
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{paused_run}");
    let paused_run_id = paused_run["id"].as_str().unwrap().to_owned();
    let (s, _) = send_as(
        &t,
        &tok_a,
        "PATCH",
        &format!("/v1/runs/{paused_run_id}"),
        None,
        Some(json!({ "state": "waiting_external", "lease_ttl_secs": 3600 })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, silent_run) = send_as(
        &t,
        &tok_never_hb,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "edge",
            "kind": "worker",
            "origin": "managed",
            "device": "mac-silent",
            "runner": "acp",
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{silent_run}");
    let silent_run_id = silent_run["id"].as_str().unwrap().to_owned();
    let (s, _) = send_as(
        &t,
        &tok_never_hb,
        "PATCH",
        &format!("/v1/runs/{silent_run_id}"),
        None,
        Some(json!({ "state": "waiting_external", "lease_ttl_secs": 3600 })),
    )
    .await;
    assert_eq!(s, 200);

    // Advance 11m (> sticky_grace_secs=10m, < paused_until=2h): sweep_expired must keep
    // paused_run_id alive and orphan silent_run_id!
    t.advance(TimeDelta::minutes(11));
    let swept = t
        .state
        .write(crate::ops::runs::sweep_expired)
        .await
        .expect("sweep");
    assert!(swept >= 1);
    let (_, paused_after) = send_as(
        &t,
        &tok_a,
        "GET",
        &format!("/v1/runs/{paused_run_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(
        paused_after["state"], "waiting_external",
        "quota-paused waiting_external run must survive sticky grace"
    );
    let (_, silent_after) = send_as(
        &t,
        &tok_never_hb,
        "GET",
        &format!("/v1/runs/{silent_run_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(
        silent_after["state"], "orphaned",
        "never-heartbeated stale device run must trigger sticky fallback"
    );

    // 4. Failed/orphaned goal run does NOT suppress retrying goal review on another device.
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({
            "slug": "goal-retry",
            "title": "Goal Retry",
            "goal": "Ship v1",
            "autopilot": true,
            "repos": [REPO]
        })),
    )
    .await;
    let gtask = t.task(WORKER, "goal-retry", "Only task").await;
    assert_eq!(t.claim(WORKER, &gtask).await.0, 200);
    assert_eq!(t.done(WORKER, &gtask, check(0)).await.0, 200);
    // Refresh mac-b heartbeat and claim goal run.
    let (s, _) = send_as(
        &t,
        &tok_b,
        "PUT",
        "/v1/devices/mac-b/heartbeat",
        None,
        Some(json!({ "runners": ["acp", "deterministic"], "repos": [REPO] })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, r) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["goal"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let goal_run_1 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    // Fail the first goal run -> goal review must become claimable again!
    let (s, _) = send_as(
        &t,
        &tok_b,
        "PATCH",
        &format!("/v1/runs/{goal_run_1}"),
        None,
        Some(json!({ "state": "starting" })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok_b,
        "PATCH",
        &format!("/v1/runs/{goal_run_1}"),
        None,
        Some(json!({ "state": "failed" })),
    )
    .await;
    assert_eq!(s, 200);
    // Fast spawn failure engages 30s backoff on the same (device, runner), then becomes
    // claimable again once backoff expires (does not permanently suppress goal retry).
    let (s, r_held) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["goal"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r_held}");
    assert!(
        r_held["claimed"].as_array().unwrap().is_empty(),
        "fast failed goal run must engage spawn_backoff on same device: {r_held}"
    );
    assert_eq!(r_held["holds_summary"][0]["reason"], "spawn_backoff");

    t.advance(TimeDelta::seconds(30));
    let (s, r) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["goal"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(
        r["claimed"][0]["run"]["kind"], "goal",
        "failed goal run must not suppress retry after spawn_backoff expires: {r}"
    );
    assert_ne!(r["claimed"][0]["run"]["id"], goal_run_1);

    // 5. ReleaseAwayOwner does not sum idle_doing notices across two distinct spells for a
    //    running agent that heartbeats in between.
    autopilot_board(&t, "spells", &[REPO], 2).await;
    let runner_agent = "t3:spell-runner";
    t.register(runner_agent, Some(REPO), None).await;
    let stask = t.task(runner_agent, "spells", "Spell task").await;
    assert_eq!(t.claim(runner_agent, &stask).await.0, 200);
    // Spell 1: silent 31m -> 1st idle_doing notice.
    t.advance(TimeDelta::minutes(31));
    assert_eq!(
        t.state
            .write(crate::ops::tasks::announce_idle_doing)
            .await
            .unwrap(),
        1
    );
    // Heartbeat -> starts a fresh spell without emitting agent_state_changed.
    t.advance(TimeDelta::minutes(4));
    t.register(runner_agent, Some(REPO), None).await;
    // Spell 2: silent 31m -> 1st notice of spell 2, then wait 6m (> 5m release grace).
    t.advance(TimeDelta::minutes(31));
    assert_eq!(
        t.state
            .write(crate::ops::tasks::announce_idle_doing)
            .await
            .unwrap(),
        1
    );
    t.advance(TimeDelta::minutes(6));
    let (s, r) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 8,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["housekeeping"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["task_id"] != stask),
        "must not sum idle_doing across distinct spells: {r}"
    );

    // 6. Claiming a queued command run from another device clears cross-device `dispatch:<other>`.
    let (s, qcmd) = send_as(
        &t,
        &tok_a,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "spells",
            "kind": "command",
            "origin": "managed",
            "device": "mac-a",
            "runner": "deterministic",
            "agent_id": "dispatch:mac-a",
            "state": "queued",
            "cost_units": 1,
            "title": "Cross-device queued cmd"
        })),
    )
    .await;
    assert_eq!(s, 200, "{qcmd}");
    let qcmd_id = qcmd["id"].as_str().unwrap().to_owned();
    let (s, r) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-b",
            "free_units": 4,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["command"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["run"]["id"], qcmd_id);
    assert_eq!(r["claimed"][0]["run"]["device"], "mac-b");
    assert!(
        r["claimed"][0]["run"]["agent_id"].is_null(),
        "claiming queued command on another device must clear cross-device dispatch agent_id: {r}"
    );

    // 7. Raising board.parallel_tasks preserves explicit cross-repo locks and stricter run locks.
    let other_repo = "github.com/example/other-repo";
    autopilot_board(&t, "lock-sync", &[REPO], 2).await;
    let ltask = t
        .task_with(
            WORKER,
            json!({
                "board": "lock-sync",
                "title": "Explicit lock task",
                "conflict_keys": [{ "key": format!("repo:{other_repo}:write"), "max": 4 }]
            }),
        )
        .await;
    let (s, lrun) = send_as(
        &t,
        &tok_a,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "lock-sync",
            "task_id": ltask,
            "kind": "worker",
            "origin": "managed",
            "device": "mac-a",
            "runner": "acp",
            "state": "running",
            "conflict_keys": [
                { "key": format!("repo:{REPO}:write"), "max": 1 },
                { "key": format!("repo:{other_repo}:write"), "max": 4 }
            ]
        })),
    )
    .await;
    assert_eq!(s, 200, "{lrun}");
    // Raise parallel_tasks 2 -> 4, then lower 4 -> 1:
    // - stricter run-level lock on REPO (max=1) must NEVER widen to 4
    // - explicit cross-repo lock on other_repo (max=4) must NEVER shrink to 1
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/lock-sync",
            Some(json!({ "parallel_tasks": 4 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let read_locks = || async {
        t.state
            .read(move |cx| {
                let mut stmt = cx.db.prepare(
                    "SELECT key, max_holders FROM conflict_locks \
                     WHERE key IN (?1, ?2) ORDER BY key",
                )?;
                let rows = stmt
                    .query_map(
                        rusqlite::params![
                            format!("repo:{REPO}:write"),
                            format!("repo:{other_repo}:write")
                        ],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
            .unwrap()
    };
    let expected_locks = vec![
        (format!("repo:{REPO}:write"), 1),
        (format!("repo:{other_repo}:write"), 4),
    ];
    assert_eq!(
        read_locks().await,
        expected_locks,
        "raising parallel_tasks must not widen stricter run-level lock"
    );
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/lock-sync",
            Some(json!({ "parallel_tasks": 1 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(
        read_locks().await,
        expected_locks,
        "lowering parallel_tasks must not shrink explicit cross-repo lock"
    );
}

#[tokio::test]
async fn dispatch_claim_honors_device_runners_preference_order() {
    let t = T::new();
    let t3_first_tok = create_device(&t, "mac-t3-first").await;
    let acp_first_tok = create_device(&t, "mac-acp-first").await;
    let t3_only_tok = create_device(&t, "mac-t3-only").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "runner-order", &[REPO], 4).await;

    // 1. Device advertising ["t3", "acp", "deterministic"] gets "acp" by default for managed
    //    autopilot workers when task has no explicit preferred_runner.
    let task_a = t
        .task(WORKER, "runner-order", "Task A (default runner)")
        .await;
    let (s, resp) = claim_as(
        &t,
        &t3_first_tok,
        json!({
            "device": "mac-t3-first",
            "free_units": 6,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], task_a);
    assert_eq!(
        resp["claimed"][0]["run"]["runner"], "acp",
        "autopilot worker must prefer acp even when device lists t3 first"
    );

    // 2. Device without "acp" falls back cleanly to "t3".
    let task_b = t
        .task(WORKER, "runner-order", "Task B (t3-only fallback)")
        .await;
    let (s, resp) = claim_as(
        &t,
        &t3_only_tok,
        json!({
            "device": "mac-t3-only",
            "free_units": 6,
            "runners": ["t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], task_b);
    assert_eq!(
        resp["claimed"][0]["run"]["runner"], "t3",
        "autopilot worker must fall back to t3 when device does not advertise acp"
    );

    // 3. Explicit task preferred_runner = "t3" still wins even when "acp" is advertised first;
    //    falls back to device order when unavailable (skipping non-LLM runners like "deterministic").
    let task_c = t
        .task_with(
            WORKER,
            json!({
                "board": "runner-order",
                "title": "Task C (explicit t3)",
                "preferred_runner": "t3",
            }),
        )
        .await;
    let (s, resp) = claim_as(
        &t,
        &acp_first_tok,
        json!({
            "device": "mac-acp-first",
            "free_units": 6,
            "runners": ["acp", "t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], task_c);
    assert_eq!(
        resp["claimed"][0]["run"]["runner"], "t3",
        "explicit task preferred_runner='t3' must override default acp preference"
    );

    let task_d = t
        .task_with(
            WORKER,
            json!({
                "board": "runner-order",
                "title": "Task D (unavailable preferred_runner)",
                "preferred_runner": "other",
            }),
        )
        .await;
    let (s, resp) = claim_as(
        &t,
        &t3_first_tok,
        json!({
            "device": "mac-t3-first",
            "free_units": 6,
            "runners": ["deterministic", "t3", "acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], task_d);
    assert_eq!(
        resp["claimed"][0]["run"]["runner"], "t3",
        "must skip deterministic and pick first supported LLM runner in slice order"
    );
}

#[tokio::test]
async fn dispatch_claim_enforces_usage_buckets_pace_limit_and_legacy_fallback() {
    let t = T::new();
    let tok = create_device(&t, "mac-ag").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "quota-test", &[REPO], 2).await;

    // Set board usage_stop_at = 80 and legacy reserve = 5.0%.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/quota-test",
            Some(json!({ "usage_stop_at": 80 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 5.0 })))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let _worker_task = t.task(WORKER, "quota-test", "LLM task held by quota").await;
    let merge_task = make_reviewed_task(
        &t,
        "quota-test",
        "Reviewed PR ready to merge",
        Some("review: pass\nPR: https://github.com/example/repo/pull/99"),
    )
    .await;

    let now = t.state.now();
    let week_reset = (now + TimeDelta::days(3)).to_rfc3339();
    let five_reset = (now + TimeDelta::hours(4)).to_rfc3339();

    // 1. Legacy fallback: antigravity/default has NO reading yet, while anthropic/default
    //    is at 85% five_hour (>= usage_stop_at=80). Claiming with quota_bucket=antigravity/default
    //    MUST fall back to anthropic/default and hold LLM worker with Quota!
    let (s, v) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage",
        None,
        Some(json!({
            "five_hour": { "percent": 85.0, "resets_at": five_reset },
            "seven_day": { "percent": 20.0, "resets_at": week_reset },
            "read_at": now.to_rfc3339(),
        })),
    )
    .await;
    assert_eq!(s, 200, "{v}");

    let claim_llm_only = json!({
        "device": "mac-ag",
        "free_units": 4,
        "runners": ["acp", "deterministic"],
        "capabilities": ["git:cloneable"],
        "repos": [REPO],
        "supported_kinds": ["worker"],
        "quota_bucket": { "provider": "antigravity", "account": "default" },
    });
    let (s, resp) = claim_as(&t, &tok, claim_llm_only.clone()).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "fallback to legacy bucket must hold LLM work over usage_stop_at: {resp}"
    );
    assert_eq!(resp["holds_summary"][0]["reason"], "quota", "{resp}");

    // 2. Raise usage_stop_at to 98 so weekly pace (not usage_stop_at) is what holds at 96%.
    //    Report antigravity/default at 96% seven_day (>= 100 - 5.0 = 95% hard line -> pace_limit=0).
    //    First reading inherits legacy 5.0% reserve so pace activates immediately!
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/quota-test",
            Some(json!({ "usage_stop_at": 98 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (s, bucket) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 10.0, "resets_at": five_reset },
            "seven_day": { "percent": 96.0, "resets_at": week_reset },
            "read_at": now.to_rfc3339(),
        })),
    )
    .await;
    assert_eq!(s, 200, "{bucket}");
    assert_eq!(bucket["reserve"], 5.0, "{bucket}");
    assert!(bucket["pace"]["hard_since"].is_string(), "{bucket}");

    // LLM worker is held by weekly pace_limit = 0 (`DispatchHoldReason::Quota`).
    let (s, resp) = claim_as(&t, &tok, claim_llm_only.clone()).await;
    assert_eq!(s, 200, "{resp}");
    assert!(resp["claimed"].as_array().unwrap().is_empty(), "{resp}");
    assert_eq!(resp["holds_summary"][0]["reason"], "quota", "{resp}");
    assert!(
        resp["holds_summary"][0]["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("pace limit (0)"),
        "expected pace_limit=0 hold detail: {resp}"
    );

    // Zero-LLM deterministic merge run MUST STILL BE CLAIMED even while pace_limit = 0!
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-ag",
            "free_units": 4,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker", "merge"],
            "quota_bucket": { "provider": "antigravity", "account": "default" },
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "merge", "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], merge_task, "{resp}");

    // 3. Once antigravity/default drops below both usage_stop_at and pace line, LLM worker proceeds
    //    even though legacy anthropic/default is still at 85% (target bucket overrides legacy).
    t.advance(TimeDelta::minutes(1));
    let later = t.state.now();
    let (s, bucket) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 15.0, "resets_at": five_reset },
            "seven_day": { "percent": 20.0, "resets_at": week_reset },
            "read_at": later.to_rfc3339(),
        })),
    )
    .await;
    assert_eq!(s, 200, "{bucket}");
    let (s, resp) = claim_as(&t, &tok, claim_llm_only).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "worker", "{resp}");
}

#[tokio::test]
async fn dispatch_claim_holds_llm_on_stale_measured_weekly_pace_breach_until_next_day_or_reset() {
    let t = T::new();
    let tok = create_device(&t, "mac-ag-stale").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "pace-stale", &[REPO], 2).await;

    // Set reserve = 4.0% on antigravity/default so 6-day pace line from anchor 0.0% is exactly 16.0%.
    let (s, v) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": 4.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let _worker_a = t.task(WORKER, "pace-stale", "LLM worker A").await;
    let _worker_b = t.task(WORKER, "pace-stale", "LLM worker B").await;
    let merge_task = make_reviewed_task(
        &t,
        "pace-stale",
        "Reviewed PR ready to merge while stale pace holds",
        Some("review: pass\nPR: https://github.com/example/repo/pull/108"),
    )
    .await;

    let t0 = t.state.now();
    // 5 days 22 hours until reset -> pace_day starts 2h before t0, next_day is 22h after t0.
    let week_reset = t0 + TimeDelta::days(6) - TimeDelta::hours(2);
    let five_reset = t0 + TimeDelta::hours(4);

    // Anchor the pace day at 0.0% -> line = (100 - 4) / 6 = 16.0%.
    let (s, bucket) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 5.0, "resets_at": five_reset.to_rfc3339() },
            "seven_day": { "percent": 0.0, "resets_at": week_reset.to_rfc3339() },
            "read_at": t0.to_rfc3339(),
        })),
    )
    .await;
    assert_eq!(s, 200, "{bucket}");
    assert!((bucket["pace"]["line"].as_f64().unwrap() - 16.0).abs() < 0.001);

    // Second reading breaches today's line by measured weekly usage: 32.6% >= 16.0%.
    t.advance(TimeDelta::minutes(1));
    let read_at = t.state.now();
    let (s, bucket) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 20.0, "resets_at": five_reset.to_rfc3339() },
            "seven_day": { "percent": 32.6, "resets_at": week_reset.to_rfc3339() },
            "read_at": read_at.to_rfc3339(),
        })),
    )
    .await;
    assert_eq!(s, 200, "{bucket}");

    // Advance 45 minutes (> USAGE_FRESH_MINUTES = 30m) while still inside the same pace day.
    t.advance(TimeDelta::minutes(45));

    let claim_llm = json!({
        "device": "mac-ag-stale",
        "free_units": 4,
        "runners": ["acp", "deterministic"],
        "capabilities": ["git:cloneable"],
        "repos": [REPO],
        "supported_kinds": ["worker"],
        "quota_bucket": { "provider": "antigravity", "account": "default" },
    });

    // Stale reading with measured 32.6% >= 16.0% still holds LLM runs with Quota!
    let (s, resp) = claim_as(&t, &tok, claim_llm.clone()).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "stale measured pace breach in same day must hold LLM worker: {resp}"
    );
    assert_eq!(resp["holds_summary"][0]["reason"], "quota", "{resp}");
    assert!(
        resp["holds_summary"][0]["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("pace limit (0)"),
        "expected pace_limit=0 hold detail: {resp}"
    );

    // Zero-LLM merge run MUST STILL BE CLAIMED while stale pace holds LLM runs.
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-ag-stale",
            "free_units": 4,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker", "merge"],
            "quota_bucket": { "provider": "antigravity", "account": "default" },
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "merge", "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], merge_task, "{resp}");

    // Once the next pace day begins (t0 + 22h), the stale same-day line hold releases!
    t.advance(TimeDelta::hours(22));
    let (s, resp) = claim_as(&t, &tok, claim_llm.clone()).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "worker", "{resp}");

    // Now report a reading breaching the hard reserve (96.0% >= 100 - 4.0) and raise
    // usage_stop_at so only pace_limit holds. Even across the next pace day (>24h later,
    // stale), hard reserve keeps holding until week_reset.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/pace-stale",
            Some(json!({ "usage_stop_at": 99 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let hard_read_at = t.state.now();
    let (s, bucket) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 10.0, "resets_at": (hard_read_at + TimeDelta::hours(4)).to_rfc3339() },
            "seven_day": { "percent": 96.0, "resets_at": week_reset.to_rfc3339() },
            "read_at": hard_read_at.to_rfc3339(),
        })),
    )
    .await;
    assert_eq!(s, 200, "{bucket}");

    // Advance 25 hours (stale + past next pace day, still before week_reset): still held!
    t.advance(TimeDelta::hours(25));
    let (s, resp) = claim_as(&t, &tok, claim_llm.clone()).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "stale hard reserve breach must keep holding across pace days until reset: {resp}"
    );
    assert_eq!(resp["holds_summary"][0]["reason"], "quota", "{resp}");

    // Advance past week_reset: hard reserve hold releases!
    t.advance(TimeDelta::days(5));
    let (s, resp) = claim_as(&t, &tok, claim_llm).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "worker", "{resp}");
}

#[tokio::test]
async fn dispatch_claim_suppresses_after_merge_train_when_board_deploy_mode_is_manual() {
    let t = T::new();
    let tok = create_device(&t, "mac-manual").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "manual-board", &[REPO], 2).await;

    let task_id = make_reviewed_task(
        &t,
        "manual-board",
        "Merge-only change",
        Some(
            "review: pass. Code looks good.\ncheck: cargo test => 0\nafter merge: build and swap desktop app\npr: https://github.com/example/repo/pull/301",
        ),
    )
    .await;

    // Even if an earlier `AFTER_MERGE_READY_NOTE` was recorded before switching deploy_mode,
    // switching the board to `manual` suppresses after-merge review trains and routes the task
    // to `merge` so the deterministic runner closes it on merge.
    let dispatch_agent = "dispatch:mac-manual";
    let (s, _) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/agents",
        Some(dispatch_agent),
        Some(json!({
            "id": dispatch_agent,
            "device": "mac-manual",
            "runtime": "claude",
            "role": "coordinator",
        })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(dispatch_agent),
        Some(json!({
            "agent": dispatch_agent,
            "kind": "note",
            "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/301\nbase: main\nleft: build and swap desktop app",
        })),
    )
    .await;
    assert_eq!(s, 200);

    t.ok(
        "PATCH",
        "/v1/boards/manual-board",
        None,
        Some(json!({ "deploy_mode": "manual" })),
    )
    .await;

    let claim_body = json!({
        "device": "mac-manual",
        "free_units": 4,
        "runners": ["acp", "deterministic"],
        "capabilities": ["git:cloneable"],
        "repos": [REPO],
        "supported_kinds": ["review", "merge"],
    });
    let (s, resp) = claim_as(&t, &tok, claim_body).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "merge", "{resp}");

    // Deploy backlog accounting excludes manual-deploy boards.
    let loaded = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::store::load_tasks(cx, "t.status = 'review'", &Vec::new())
        })
        .unwrap();
    let (pre_merge, post_merge) = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::count_review_and_deploy_backlogs(cx, &loaded)
        })
        .unwrap();
    let slug: board_proto::BoardSlug = "manual-board".parse().unwrap();
    assert_eq!(pre_merge.get(&slug).copied().unwrap_or(0), 1);
    assert_eq!(post_merge.get(&slug).copied().unwrap_or(0), 0);
}

#[tokio::test]
async fn dispatch_claim_routes_after_merge_checks_from_merge_to_review_and_back_to_merge() {
    let t = T::new();
    let tok = create_device(&t, "mac-after").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "after-merge", &[REPO], 2).await;

    // Custom (non-upgrade.sh) after-merge check routes to the LLM `AfterMerge` review judge.
    let task_id = make_reviewed_task(
        &t,
        "after-merge",
        "Deploy-checked change",
        Some(
            "review: pass. Code looks good.\ncheck: cargo test => 0\nafter merge: verify live /healthz and custom migration smoke test\npr: https://github.com/example/repo/pull/300",
        ),
    )
    .await;

    let claim_body = json!({
        "device": "mac-after",
        "free_units": 4,
        "runners": ["acp", "deterministic"],
        "capabilities": ["git:cloneable"],
        "repos": [REPO],
        "supported_kinds": ["review", "merge"],
    });

    // 1. Before the merged handoff note: server dispatches `merge` to merge the PR first.
    let (s, resp) = claim_as(&t, &tok, claim_body.clone()).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "merge", "{resp}");
    let merge_run_id = resp["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // Dispatcher merges PR, writes the Trail Rule handoff note, and finishes the merge run.
    let dispatch_agent = "dispatch:mac-after";
    let (s, _) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/agents",
        Some(dispatch_agent),
        Some(json!({
            "id": dispatch_agent,
            "device": "mac-after",
            "runtime": "claude",
            "role": "coordinator",
        })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{merge_run_id}"),
        None,
        Some(json!({ "state": "starting", "agent_id": dispatch_agent })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{merge_run_id}"),
        None,
        Some(json!({ "state": "running", "agent_id": dispatch_agent })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, note_resp) = send_as(
        &t,
        &tok,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(dispatch_agent),
        Some(json!({
            "agent": dispatch_agent,
            "kind": "note",
            "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/300\nbase: main\nleft: deploy/upgrade.sh --yes",
        })),
    )
    .await;
    assert_eq!(s, 200, "{note_resp}");
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{merge_run_id}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "status": "awaiting_after_merge",
                "pr_url": "https://github.com/example/repo/pull/300",
            },
        })),
    )
    .await;
    assert_eq!(s, 200);

    // 2. After the merged handoff note: server dispatches `review` titled `after-merge ...`.
    let (s, resp) = claim_as(&t, &tok, claim_body.clone()).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "review", "{resp}");
    assert!(
        resp["claimed"][0]["run"]["title"]
            .as_str()
            .unwrap()
            .starts_with("after-merge "),
        "{resp}"
    );
    let after_run_id = resp["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // After-merge judge starts, posts a clean `review: pass` (no `after merge:` lines), ends.
    let after_reviewer = "t3:after-reviewer";
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(after_reviewer),
            Some(json!({
                "id": after_reviewer,
                "runtime": "claude",
                "device": "mac-after",
                "repo": REPO,
            })),
        )
        .await
        .0,
        200
    );
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{after_run_id}"),
        None,
        Some(json!({ "state": "starting", "agent_id": after_reviewer })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{after_run_id}"),
        None,
        Some(json!({ "state": "running", "agent_id": after_reviewer })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, pass2) = send_as(
        &t,
        &tok,
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(after_reviewer),
        Some(json!({
            "agent": after_reviewer,
            "kind": "decision",
            "text": "review: pass. Deployed cleanly.\ncheck: deploy/upgrade.sh --yes => 0\npr: https://github.com/example/repo/pull/300",
        })),
    )
    .await;
    assert_eq!(s, 200, "{pass2}");
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{after_run_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(s, 200);

    // 3. Now that a clean pass stands without `after merge:` lines: server dispatches `merge`
    //    to close the task.
    let (s, resp) = claim_as(&t, &tok, claim_body).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "merge", "{resp}");
    let close_run_id = resp["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{close_run_id}"),
        None,
        Some(json!({ "state": "running", "agent_id": dispatch_agent })),
    )
    .await;
    assert_eq!(s, 200);
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{close_run_id}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "status": "merged_and_done",
                "pr_url": "https://github.com/example/repo/pull/300",
            },
        })),
    )
    .await;
    assert_eq!(s, 200);

    // 4. Verify run_outcomes / scheduler stats: `awaiting_after_merge` does not record
    //    merge-completion metrics, and the clean two-stage pass counts as 1 review round
    //    with first_pass_merge_rate == 1.0.
    let (s, stats) = t
        .as_user("GET", "/v1/stats/scheduler?board=after-merge", None)
        .await;
    assert_eq!(s.as_u16(), 200, "{stats}");
    assert_eq!(stats["first_pass_merge_rate"], json!(1.0), "{stats}");
    assert_eq!(stats["avg_review_rounds"], json!(1.0), "{stats}");
}

#[tokio::test]
async fn housekeeping_releases_late_first_idle_notice_ended_during_grace_and_skips_active_delegate()
{
    let t = T::new();
    let tok = create_device(&t, "runner-hk").await;
    autopilot_board(&t, "hk-late", &[REPO], 3).await;

    let claim_hk = || {
        json!({
            "device": "runner-hk",
            "free_units": 8,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["housekeeping"]
        })
    };

    // 1. Late first `idle_doing` notice (arriving at >= 2 * doing_idle_secs): the server emits
    //    only ONE notice and never sends a separate repeat, so housekeeping must still release
    //    once the 5-minute grace window passes — even if T3 closes the idle session (`ended`,
    //    which bumps `last_seen`) during that grace window.
    let late_owner = "t3:late-owner";
    t.register(late_owner, Some(REPO), None).await;
    let late_task = t
        .task(late_owner, "hk-late", "Late first notice task")
        .await;
    assert_eq!(t.claim(late_owner, &late_task).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/agents/{late_owner}/state"),
        Some(late_owner),
        Some(json!({ "state": "idle", "paused_until": null })),
    )
    .await;
    // Jump directly past twice `doing_idle_secs` (65m > 60m) before the first sweeper tick.
    t.advance(TimeDelta::minutes(65));
    assert_eq!(
        t.state
            .write(crate::ops::tasks::announce_idle_doing)
            .await
            .unwrap(),
        1
    );
    // Confirm the server emits no second notice for this spell.
    t.advance(TimeDelta::minutes(1));
    assert_eq!(
        t.state
            .write(crate::ops::tasks::announce_idle_doing)
            .await
            .unwrap(),
        0
    );
    // T3 closes the idle session during the grace window, updating `last_seen > noticed_at`.
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "POST",
        &format!("/v1/agents/{late_owner}/state"),
        Some(late_owner),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;
    // Still inside the 5-minute grace window (2m elapsed): not claimable yet.
    let (s, resp) = claim_as(&t, &tok, claim_hk()).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "must wait out release grace after late first notice: {resp}"
    );
    // Past the 5-minute grace window (+4m -> 6m total since notice): claimed as ReleaseAwayOwner!
    t.advance(TimeDelta::minutes(4));
    let (s, resp) = claim_as(&t, &tok, claim_hk()).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(
        resp["claimed"][0]["housekeeping_action"]["action"],
        "release_away_owner"
    );
    assert_eq!(
        resp["claimed"][0]["housekeeping_action"]["task_id"],
        late_task
    );
    assert_eq!(
        resp["claimed"][0]["housekeeping_action"]["owner"],
        late_owner
    );

    // 2. An active delegated child (`t3_parent` pointing to the away owner) must suppress
    //    `ReleaseAwayOwner` even after the repeat notice + grace.
    let parent = "t3:parent-away";
    let child = "t3:child-working";
    t.register(parent, Some(REPO), None).await;
    let delegated_task = t.task(parent, "hk-late", "Task with active delegate").await;
    assert_eq!(t.claim(parent, &delegated_task).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/agents/{parent}/state"),
        Some(parent),
        Some(json!({ "state": "idle", "paused_until": null })),
    )
    .await;
    // Emit both idle notices while no delegate exists.
    t.advance(TimeDelta::minutes(31));
    assert_eq!(
        t.state
            .write(crate::ops::tasks::announce_idle_doing)
            .await
            .unwrap(),
        1
    );
    t.advance(TimeDelta::minutes(30));
    assert_eq!(
        t.state
            .write(crate::ops::tasks::announce_idle_doing)
            .await
            .unwrap(),
        1
    );
    // A delegated child starts running during the grace window.
    t.advance(TimeDelta::minutes(2));
    t.ok(
        "POST",
        "/v1/agents",
        Some(child),
        Some(json!({
            "id": child,
            "runtime": "claude",
            "device": "mac",
            "role": "worker",
            "repo": REPO,
            "native_ids": { "t3_parent": "parent-away" }
        })),
    )
    .await;
    // Past the 5-minute grace window: active delegate suppresses ReleaseAwayOwner.
    t.advance(TimeDelta::minutes(4));
    let (s, resp) = claim_as(&t, &tok, claim_hk()).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["task_id"] != delegated_task),
        "active delegated child must suppress ReleaseAwayOwner: {resp}"
    );

    // 3. An `idle` owner that actively calls a board API during the grace window updates
    //    `last_seen > noticed_at` without transitioning to `running` (`touch_agent` only
    //    revives `ended`), so housekeeping must NOT release its task.
    let active_idle = "t3:active-idle-owner";
    t.register(active_idle, Some(REPO), None).await;
    let active_task = t
        .task(active_idle, "hk-late", "Idle owner active in grace")
        .await;
    assert_eq!(t.claim(active_idle, &active_task).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/agents/{active_idle}/state"),
        Some(active_idle),
        Some(json!({ "state": "idle", "paused_until": null })),
    )
    .await;
    t.advance(TimeDelta::minutes(65));
    assert_eq!(
        t.state
            .write(crate::ops::tasks::announce_idle_doing)
            .await
            .unwrap(),
        1
    );
    // Owner posts a note during the 5-minute grace window while still marked `idle`.
    t.advance(TimeDelta::minutes(2));
    t.ok(
        "POST",
        &format!("/v1/tasks/{active_task}/notes"),
        Some(active_idle),
        Some(json!({
            "agent": active_idle,
            "kind": "note",
            "text": "Still working during grace"
        })),
    )
    .await;
    // Past the 5-minute grace window: active `idle` owner must keep its task.
    t.advance(TimeDelta::minutes(4));
    let (s, resp) = claim_as(&t, &tok, claim_hk()).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["task_id"] != active_task),
        "idle owner that called board API during grace must not be released: {resp}"
    );
}

#[tokio::test]
async fn merge_per_task_cooldown_prevents_head_of_line_blocking_and_suppresses_unclear() {
    let t = T::new();
    let tok = create_device(&t, "mac-merge").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;

    let repo_a = "github.com/example/alpha";
    let repo_b = "github.com/example/beta";
    autopilot_board(&t, "alpha", &[repo_a], 2).await;
    autopilot_board(&t, "beta", &[repo_b], 2).await;

    // p1 task on alpha (scores #1) + p2 task on beta (scores #2).
    let p1_task = make_reviewed_task(
        &t,
        "alpha",
        "P1 failing checks PR",
        Some("review: pass. LGTM\npr: https://github.com/example/alpha/pull/1"),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &p1_task, json!({ "priority": "p1" }))
            .await
            .0,
        200
    );
    t.advance(TimeDelta::seconds(5));
    let p2_task = make_reviewed_task(
        &t,
        "beta",
        "P2 clean PR",
        Some("review: pass. LGTM\npr: https://github.com/example/beta/pull/2"),
    )
    .await;

    let merge_claim = || {
        json!({
            "device": "mac-merge",
            "free_units": 4,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [repo_a, repo_b],
            "supported_kinds": ["merge"],
        })
    };

    // 1. First claim picks p1_task; it finishes as `deferred` ("checks failed ...").
    let (s, r1) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r1}");
    assert_eq!(r1["claimed"][0]["task_id"], p1_task);
    let run1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    // Simulate DeterministicRunner posting its own finding note during the run.
    t.ok(
        "POST",
        &format!("/v1/tasks/{p1_task}/notes"),
        Some(REVIEWER),
        Some(json!({ "agent": REVIEWER, "kind": "finding", "text": "finding: checks failed on abc" })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({
                "state": "succeeded",
                "outcome": { "status": "deferred", "reason": "checks failed on abc: rust" }
            })),
        )
        .await
        .0,
        200
    );

    // Immediately (t + 0s), p2_task on beta is claimed — zero Head-of-Line blocking!
    let (s, r2) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r2}");
    assert_eq!(r2["claimed"].as_array().unwrap().len(), 1, "{r2}");
    assert_eq!(r2["claimed"][0]["task_id"], p2_task);
    let run2 = r2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "succeeded", "outcome": { "status": "merged_and_done" } })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.done(WORKER, &p2_task, check(0)).await.0.as_u16(), 200);

    // 2. Verify 300s cooldown for `checks failed`: skipped at 299s, re-offered at 300s.
    t.advance(TimeDelta::seconds(299));
    let (s, r_skip) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r_skip}");
    assert!(
        r_skip["claimed"].as_array().unwrap().is_empty(),
        "checks-failed merge must stay in 300s cooldown at 299s: {r_skip}"
    );
    t.advance(TimeDelta::seconds(1));
    let (s, r_retry) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r_retry}");
    assert_eq!(r_retry["claimed"][0]["task_id"], p1_task);
    let run3 = r_retry["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 3. Verify 60s cooldown for generic `deferred` ("checks still pending"): skipped at 59s,
    //    re-offered at 60s.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3}"),
            None,
            Some(json!({
                "state": "succeeded",
                "outcome": { "status": "deferred", "reason": "checks still pending" }
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(59));
    let (s, r_skip2) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r_skip2}");
    assert!(r_skip2["claimed"].as_array().unwrap().is_empty());
    t.advance(TimeDelta::seconds(1));
    let (s, r_retry2) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r_retry2}");
    assert_eq!(r_retry2["claimed"][0]["task_id"], p1_task);
    let run4 = r_retry2["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 4. Verify 120s cooldown for `failed` merge run, broken early by a newer `note_added`.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run4}"),
            None,
            Some(json!({ "state": "failed", "reason": "gh timeout" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(119));
    let (s, r_fail_skip) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r_fail_skip}");
    assert!(r_fail_skip["claimed"].as_array().unwrap().is_empty());
    // Adding a note after `ended_at` breaks the failed cooldown immediately!
    t.ok(
        "POST",
        &format!("/v1/tasks/{p1_task}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "note", "text": "retried CI" })),
    )
    .await;
    let (s, r_fail_retry) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r_fail_retry}");
    assert_eq!(r_fail_retry["claimed"][0]["task_id"], p1_task);
    let run5 = r_fail_retry["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 5. Verify `unclear` suppression (agent-board-699): stays suppressed across time AND
    //    plain notes until a newer `review: pass` note or newer move to `review` occurs!
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run5}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run5}"),
            None,
            Some(json!({
                "state": "succeeded",
                "outcome": {
                    "status": "unclear",
                    "reason": "https://github.com/other/repo/pull/37 is in none of the board's repositories"
                }
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::hours(2));
    t.ok(
        "POST",
        &format!("/v1/tasks/{p1_task}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "finding", "text": "plain note does not clear unclear" })),
    )
    .await;
    let (s, r_unclear_skip) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r_unclear_skip}");
    assert!(
        r_unclear_skip["claimed"].as_array().unwrap().is_empty(),
        "unclear merge outcome must stay suppressed until newer pass note or review move: {r_unclear_skip}"
    );

    // Posting a newer `review: pass` note immediately re-offers merge for p1_task!
    t.ok(
        "POST",
        &format!("/v1/tasks/{p1_task}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "review: pass. Fixed PR link.\npr: none"
        })),
    )
    .await;
    let (s, r_reoffer) = claim_as(&t, &tok, merge_claim()).await;
    assert_eq!(s, 200, "{r_reoffer}");
    assert_eq!(
        r_reoffer["claimed"][0]["task_id"], p1_task,
        "newer review: pass note must clear unclear suppression: {r_reoffer}"
    );
}

#[tokio::test]
async fn review_backlog_backpressure_holds_workers_but_allows_review_and_merge() {
    let t = T::new();
    let tok = create_device(&t, "mac-bp").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    // parallel_tasks=1 => review_backlog_limit = max(3, 1 * 2) = 3.
    autopilot_board(&t, "bp", &[REPO], 1).await;

    let worker_task = t.task(WORKER, "bp", "New ready worker task").await;
    let _rev1 = make_reviewed_task(&t, "bp", "Review 1", None).await;
    let _rev2 =
        make_reviewed_task(&t, "bp", "Review 2", Some("review: pass. LGTM\npr: none")).await;

    let claim_kinds = |kinds: &[&str]| {
        json!({
            "device": "mac-bp",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": kinds,
        })
    };

    // With 2 tasks in review (< limit 3), Worker IS admitted.
    let (s, r) = claim_as(&t, &tok, claim_kinds(&["worker"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["task_id"], worker_task);
    let w_run = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{w_run}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // Add a 3rd task in review (count 3 >= limit 3): Worker is HELD with Capacity!
    let rev3 = make_reviewed_task(&t, "bp", "Review 3", None).await;
    let (s, r_held) = claim_as(&t, &tok, claim_kinds(&["worker"])).await;
    assert_eq!(s, 200, "{r_held}");
    assert!(
        r_held["claimed"].as_array().unwrap().is_empty(),
        "worker must be held when review backlog >= limit: {r_held}"
    );
    assert_eq!(r_held["holds_summary"][0]["reason"], "capacity");
    assert!(
        r_held["holds_summary"][0]["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("paused new workers while 3 tasks wait in review (limit 3)"),
        "{r_held}"
    );

    // Review and Merge MUST STILL be admitted while workers are paused!
    let (s, r_drain) = claim_as(&t, &tok, claim_kinds(&["review", "merge"])).await;
    assert_eq!(s, 200, "{r_drain}");
    assert_eq!(r_drain["claimed"].as_array().unwrap().len(), 1, "{r_drain}");
    assert_eq!(r_drain["claimed"][0]["run"]["kind"], "merge");

    let (s, r_rev) = claim_as(&t, &tok, claim_kinds(&["review"])).await;
    assert_eq!(s, 200, "{r_rev}");
    assert_eq!(r_rev["claimed"].as_array().unwrap().len(), 1, "{r_rev}");
    assert_eq!(r_rev["claimed"][0]["run"]["kind"], "review");

    // Raising parallel_tasks=2 raises review_backlog_limit to max(3, 2 * 2) = 4, so 3 waiting
    // tasks now allow a Worker, while a 4th pauses Workers again until one drains.
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/bp",
            Some(json!({ "parallel_tasks": 2 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let rev4 = make_reviewed_task(&t, "bp", "Review 4", None).await;
    let (s, r_held4) = claim_as(&t, &tok, claim_kinds(&["worker"])).await;
    assert_eq!(s, 200, "{r_held4}");
    assert!(r_held4["claimed"].as_array().unwrap().is_empty());
    assert!(
        r_held4["holds_summary"][0]["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("4 tasks wait in review (limit 4)"),
        "{r_held4}"
    );

    // Drain rev3 and rev4 -> review count drops below 4 (to 2) -> Worker immediately resumes!
    assert_eq!(t.done(WORKER, &rev3, check(0)).await.0.as_u16(), 200);
    assert_eq!(t.done(WORKER, &rev4, check(0)).await.0.as_u16(), 200);
    let (s, r_resumed) = claim_as(&t, &tok, claim_kinds(&["worker"])).await;
    assert_eq!(s, 200, "{r_resumed}");
    assert_eq!(r_resumed["claimed"][0]["task_id"], worker_task);
}

#[tokio::test]
async fn verdict_and_triage_batch_coalescing_debounce() {
    let t = T::new();
    let tok = create_device(&t, "runner-deb").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "b-wait", &[REPO], 2).await;
    autopilot_board(&t, "b-p1", &[REPO], 2).await;
    autopilot_board(&t, "b-batch", &[REPO], 2).await;
    // Disable daily `curate` on `b-wait` and `b-batch` to test immediate non-curate Verdict
    // batch coalescing for P2 proposals (`b-p1` keeps curate enabled to pin P1 fast-lane).
    for slug in ["b-wait", "b-batch"] {
        let (s, _) = t
            .as_user(
                "PATCH",
                &format!("/v1/boards/{slug}"),
                Some(json!({ "curate_every_secs": 0 })),
            )
            .await;
        assert_eq!(s.as_u16(), 200);
    }

    let claim_verdict = || {
        json!({
            "device": "runner-deb",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["verdict"],
            "max_claims": 4
        })
    };

    // 1. Single P2 proposal waits while < 90s.
    let wait_prop = t
        .task_with(
            WORKER,
            json!({ "board": "b-wait", "title": "Single P2 prop", "body": "Proposal: wait 90s" }),
        )
        .await;
    t.advance(TimeDelta::seconds(45));
    let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "single P2 proposal must wait within 90s debounce window: {r}"
    );

    // 2. Single P1 proposal dispatches immediately (< 90s).
    let p1_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "b-p1",
                "title": "Urgent P1 prop",
                "body": "Proposal: urgent fix",
                "priority": "p1"
            }),
        )
        .await;
    let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1, "{r}");
    assert_eq!(r["claimed"][0]["task_id"], p1_prop);

    // 3. Three P2 proposals in the same group dispatch immediately as a 3-item batch.
    let mut batch_ids = Vec::new();
    for i in 1..=3 {
        batch_ids.push(
            t.task_with(
                WORKER,
                json!({
                    "board": "b-batch",
                    "title": format!("Batch prop {i}"),
                    "body": format!("Proposal: batch item {i}")
                }),
            )
            .await,
        );
    }
    let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1, "{r}");
    assert_eq!(r["claimed"][0]["board"], "b-batch");
    assert_eq!(r["claimed"][0]["tasks"], json!(batch_ids));

    // 4. Single P2 proposal on `b-wait` still waits at 89s, then dispatches at >= 90s.
    t.advance(TimeDelta::seconds(44));
    let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r}");
    assert!(r["claimed"].as_array().unwrap().is_empty(), "at 89s: {r}");

    t.advance(TimeDelta::seconds(1));
    let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1, "{r}");
    assert_eq!(r["claimed"][0]["task_id"], wait_prop);

    // 5. Triage debounce on `board-feedback`: single P2 waits < 90s, 3 P2 dispatch immediately,
    //    and single P2 dispatches once 90s elapses.
    let fb1 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Slow command\ndetails" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let claim_triage = || {
        json!({
            "device": "runner-deb",
            "free_units": 8,
            "runners": ["acp"],
            "supported_kinds": ["triage"],
            "max_claims": 2
        })
    };
    let (s, r) = claim_as(&t, &tok, claim_triage()).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "single P2 feedback item must wait in debounce window: {r}"
    );

    // Adding 2 more distinct feedback items reaches batch size 3 -> dispatches immediately!
    let fb2 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Broken cache\ndetails" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let fb3 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Stale lease\ndetails" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(fb1, fb2);
    assert_ne!(fb2, fb3);
    let (s, r) = claim_as(&t, &tok, claim_triage()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1, "{r}");
    assert_eq!(r["claimed"][0]["run"]["kind"], "triage");
    assert_eq!(r["claimed"][0]["tasks"], json!([fb1, fb2, fb3]));

    // 6. Setting `judge_batch_debounce_secs = 0` disables debounce for single P2 items.
    let t0 = T::with(|cfg| {
        cfg.defaults.judge_batch_debounce_secs = 0;
    });
    let tok0 = create_device(&t0, "runner-zero").await;
    t0.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t0, "no-deb", &[REPO], 2).await;
    let (s, _) = t0
        .as_user(
            "PATCH",
            "/v1/boards/no-deb",
            Some(json!({ "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let p_now = t0
        .task_with(
            WORKER,
            json!({ "board": "no-deb", "title": "Immediate prop", "body": "Proposal: now" }),
        )
        .await;
    let (s, r) = claim_as(
        &t0,
        &tok0,
        json!({
            "device": "runner-zero",
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["verdict"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["task_id"], p_now);
}

#[tokio::test]
async fn goal_review_honors_start_time_and_per_board_interval() {
    let t = T::new();
    let tok = create_device(&t, "runner-goal").await;
    t.register(WORKER, Some(REPO), None).await;

    let claim_goal = || {
        json!({
            "device": "runner-goal",
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["goal"]
        })
    };

    // 1. agent-board-658: TaskDone older than the last succeeded goal judge's `started_at`
    //    must NOT re-trigger a second goal run, even if newer than its `created_at`.
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({
            "slug": "goal-start",
            "title": "Goal Start",
            "goal": "Ship cleanly",
            "autopilot": true,
            "repos": [REPO]
        })),
    )
    .await;
    let t1 = t.task(WORKER, "goal-start", "Task 1").await;
    assert_eq!(t.claim(WORKER, &t1).await.0, 200);
    assert_eq!(t.done(WORKER, &t1, check(0)).await.0.as_u16(), 200);

    // Lease goal run at t+10s (`created_at`), complete another task at t+15s, start goal run
    // at t+20s (`started_at`), and succeed at t+30s (`ended_at`).
    t.advance(TimeDelta::seconds(10));
    let (s, r) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["board"], "goal-start");
    assert_eq!(r["claimed"][0]["task_id"], t1);
    assert_eq!(r["claimed"][0]["tasks"], json!([t1]));
    let g1 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    t.advance(TimeDelta::seconds(5));
    let t2 = t
        .task(WORKER, "goal-start", "Task 2 before goal start")
        .await;
    assert_eq!(t.claim(WORKER, &t2).await.0, 200);
    assert_eq!(t.done(WORKER, &t2, check(0)).await.0.as_u16(), 200);

    t.advance(TimeDelta::seconds(5));
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{g1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(10));
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{g1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // No second goal review: t2 finished before g1 started!
    let (s, r) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "TaskDone before goal started_at must not re-trigger: {r}"
    );

    // A TaskDone AFTER g1 started DOES trigger a goal review on a board with no interval.
    t.advance(TimeDelta::seconds(5));
    let t3 = t.task(WORKER, "goal-start", "Task 3 after goal").await;
    assert_eq!(t.claim(WORKER, &t3).await.0, 200);
    assert_eq!(t.done(WORKER, &t3, check(0)).await.0.as_u16(), 200);
    let (s, r) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["board"], "goal-start");
    let g2 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{g2}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{g2}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 2. agent-board-604: Per-board `goal_review_every_secs` (6h = 21600s) throttles follow-up
    //    goal runs until 6h elapse after the last goal review completed.
    t.ok(
        "PATCH",
        "/v1/boards/goal-start",
        None,
        Some(json!({ "goal_review_every_secs": 21_600 })),
    )
    .await;
    t.advance(TimeDelta::minutes(30));
    let t4 = t
        .task(WORKER, "goal-start", "Task 4 inside 6h window")
        .await;
    assert_eq!(t.claim(WORKER, &t4).await.0, 200);
    assert_eq!(t.done(WORKER, &t4, check(0)).await.0.as_u16(), 200);
    let (s, r) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "goal review must be throttled inside 6h interval: {r}"
    );

    // Advance past 6h from g2 completion -> goal review is now eligible!
    t.advance(TimeDelta::minutes(330));
    let (s, r) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["board"], "goal-start");
    assert_eq!(r["claimed"][0]["run"]["kind"], "goal");
    let g3 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{g3}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{g3}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 3. `feedback_board` (`kind = inbox`) NEVER runs goal reviews, even if
    //    `goal_review_every_secs` is cleared to NULL, and setting `goal_review_every_secs = 0`
    //    on a project board also disables goal reviews.
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({
            "slug": "board-feedback",
            "title": "Feedback",
            "goal": "Keep friction low",
            "autopilot": true,
            "repos": [REPO]
        })),
    )
    .await;
    t.ok(
        "PATCH",
        "/v1/boards/board-feedback",
        None,
        Some(json!({ "goal_review_every_secs": null })),
    )
    .await;
    let f1 = t.task(WORKER, "board-feedback", "FB 1").await;
    assert_eq!(t.claim(WORKER, &f1).await.0, 200);
    assert_eq!(t.done(WORKER, &f1, check(0)).await.0.as_u16(), 200);
    let (s, r) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "inbox board-feedback must never run goal review: {r}"
    );
    // Disabling goal review on a project board via `goal_review_every_secs = 0` also skips Goal.
    t.ok(
        "PATCH",
        "/v1/boards/goal-start",
        None,
        Some(json!({ "goal_review_every_secs": 0 })),
    )
    .await;
    let d3 = t.task(WORKER, "goal-start", "Done 3").await;
    assert_eq!(t.claim(WORKER, &d3).await.0, 200);
    assert_eq!(t.done(WORKER, &d3, check(0)).await.0.as_u16(), 200);
    let (s, r) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "project board with goal_review_every_secs=0 must not run goal review: {r}"
    );
}

#[tokio::test]
async fn goal_review_cooldown_counts_started_non_succeeded_runs_and_notes() {
    let t = T::new();
    let tok_a = create_device(&t, "runner-goal-a").await;
    let tok_b = create_device(&t, "runner-goal-b").await;
    t.register(WORKER, Some(REPO), None).await;

    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({
            "slug": "goal-cool",
            "title": "Goal Cooldown",
            "goal": "Ship zero-waste goal reviews",
            "autopilot": true,
            "repos": [REPO]
        })),
    )
    .await;
    let updated = t
        .ok(
            "PATCH",
            "/v1/boards/goal-cool",
            None,
            Some(json!({ "goal_review_every_secs": 21_600 })),
        )
        .await;
    assert_eq!(updated["goal_review_every_secs"], 21_600);

    let t1 = t.task(WORKER, "goal-cool", "Initial done task").await;
    assert_eq!(t.claim(WORKER, &t1).await.0, 200);
    assert_eq!(t.done(WORKER, &t1, check(0)).await.0.as_u16(), 200);

    let claim_goal = |dev: &str| {
        json!({
            "device": dev,
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["goal"]
        })
    };

    // 1. Started `failed` goal run must engage the 6h `goal_review_every_secs` cooldown,
    //    then allow retry once 6h elapse (without permanently suppressing `t1`).
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    let g1 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(10));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g1}"),
            None,
            Some(json!({ "state": "failed", "reason": "turn timeout" })),
        )
        .await
        .0,
        200
    );
    // 94 minutes later: must still be throttled inside 6h cooldown.
    t.advance(TimeDelta::minutes(94));
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "started failed goal run must enforce 6h cooldown: {r}"
    );
    // Past 6h from g1 completion: retry becomes eligible.
    t.advance(TimeDelta::minutes(266));
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    let g2 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_ne!(g2, g1);

    // 2. `orphaned` goal run (expired lease) must also enforce 6h cooldown.
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g2}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(5));
    let swept = t
        .state
        .write(crate::ops::runs::sweep_expired)
        .await
        .unwrap();
    assert_eq!(swept, 1);
    t.advance(TimeDelta::minutes(94));
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "orphaned goal run must enforce 6h cooldown: {r}"
    );
    t.advance(TimeDelta::minutes(266));
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    let g3 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 3. `preempted` goal run must enforce 6h cooldown.
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g3}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(2));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g3}"),
            None,
            Some(json!({ "state": "preempted", "reason": "host reboot" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(94));
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "preempted goal run must enforce 6h cooldown: {r}"
    );
    t.advance(TimeDelta::minutes(266));
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    let g4 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 4. Started `cancelled` goal run must enforce 6h cooldown.
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g4}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(2));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g4}"),
            None,
            Some(json!({ "state": "cancelled", "reason": "operator cancelled" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(94));
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "started cancelled goal run must enforce 6h cooldown: {r}"
    );
    t.advance(TimeDelta::minutes(266));

    // 5. Unstarted pre-run `cancelled` (e.g. missing local project) and unstarted pre-run
    //    `failed` (0-token spawn failure) must NOT lock healthy sibling runners out for 6h.
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    let g5 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g5}"),
            None,
            Some(json!({ "state": "starting" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g5}"),
            None,
            Some(json!({ "state": "cancelled", "reason": "project missing locally" })),
        )
        .await
        .0,
        200
    );
    let (s, r) = claim_as(&t, &tok_a, claim_goal("runner-goal-a")).await;
    assert_eq!(s, 200, "{r}");
    let g6 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g6}"),
            None,
            Some(json!({ "state": "starting" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{g6}"),
            None,
            Some(json!({ "state": "failed", "reason": "spawn binary missing" })),
        )
        .await
        .0,
        200
    );
    // Healthy sibling device `runner-goal-b` can claim immediately without waiting 6h.
    let (s, r) = claim_as(&t, &tok_b, claim_goal("runner-goal-b")).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(
        r["claimed"][0]["run"]["kind"], "goal",
        "unstarted spawn failure on runner-a must not 6h-cooldown runner-b: {r}"
    );
    let g7 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 6. If a goal judge records a `goal review:` decision note on `t1` before its run is
    //    orphaned, `t1` must NOT re-trigger even after 6h elapse; and a subsequent `t2` done
    //    within 6h of a manual `goal review:` note must still honor the 6h cooldown.
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PATCH",
            &format!("/v1/runs/{g7}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "POST",
        &format!("/v1/tasks/{t1}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "decision",
            "text": "goal review: no new tasks needed"
        })),
    )
    .await;
    t.advance(TimeDelta::minutes(5));
    let swept = t
        .state
        .write(crate::ops::runs::sweep_expired)
        .await
        .unwrap();
    assert_eq!(swept, 1);
    // Advance 7h past cooldown: `t1` already has a `goal review:` note, so no duplicate run.
    t.advance(TimeDelta::hours(7));
    let (s, r) = claim_as(&t, &tok_b, claim_goal("runner-goal-b")).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "task already carrying a goal review: decision note must not re-trigger: {r}"
    );

    // Completing `t2`, recording a manual `goal review:` note on `t2`, then completing `t3`
    // 30 minutes later must enforce the 6h cooldown from the note timestamp.
    let t2 = t.task(WORKER, "goal-cool", "Second done task").await;
    assert_eq!(t.claim(WORKER, &t2).await.0, 200);
    assert_eq!(t.done(WORKER, &t2, check(0)).await.0.as_u16(), 200);
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "POST",
        &format!("/v1/tasks/{t2}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "decision",
            "text": "goal review: manual audit complete"
        })),
    )
    .await;
    t.advance(TimeDelta::minutes(30));
    let t3 = t
        .task(WORKER, "goal-cool", "Third done task inside cooldown")
        .await;
    assert_eq!(t.claim(WORKER, &t3).await.0, 200);
    assert_eq!(t.done(WORKER, &t3, check(0)).await.0.as_u16(), 200);
    let (s, r) = claim_as(&t, &tok_b, claim_goal("runner-goal-b")).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "manual goal review: decision note must enforce 6h cooldown for subsequent task_done: {r}"
    );
    t.advance(TimeDelta::minutes(330));
    let (s, r) = claim_as(&t, &tok_b, claim_goal("runner-goal-b")).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(
        r["claimed"][0]["task_id"], t3,
        "goal review must resume for t3 once 6h cooldown elapses: {r}"
    );
}

#[tokio::test]
async fn goal_review_names_exact_last_finished_task_on_board_with_over_25_done_tasks() {
    let t = T::new();
    let tok = create_device(&t, "runner-goal-many").await;
    t.register(WORKER, Some(REPO), None).await;
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({
            "slug": "many",
            "title": "Many Done",
            "goal": "Ship reliably",
            "autopilot": true,
            "repos": [REPO]
        })),
    )
    .await;

    // Create 26 tasks; finish tasks #2..=#26 first, then finish task #1 LAST so the last
    // finished task is NOT the highest id and would not be identifiable from priority/id order.
    let mut ids = Vec::new();
    for i in 1..=26 {
        ids.push(t.task(WORKER, "many", &format!("Task {i}")).await);
    }
    for id in ids.iter().skip(1) {
        t.advance(TimeDelta::seconds(5));
        assert_eq!(t.claim(WORKER, id).await.0, 200);
        assert_eq!(t.done(WORKER, id, check(0)).await.0.as_u16(), 200);
    }
    t.advance(TimeDelta::seconds(5));
    let last_finished = &ids[0];
    assert_eq!(t.claim(WORKER, last_finished).await.0, 200);
    assert_eq!(
        t.done(WORKER, last_finished, check(0)).await.0.as_u16(),
        200
    );

    // Claiming a Goal run names `last_finished` directly in `task_id`, `tasks`, and `run.task_id`.
    let claim_goal = || {
        json!({
            "device": "runner-goal-many",
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["goal"]
        })
    };
    let (s, r) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["run"]["kind"], "goal");
    assert_eq!(r["claimed"][0]["task_id"], *last_finished);
    assert_eq!(r["claimed"][0]["run"]["task_id"], *last_finished);
    assert_eq!(r["claimed"][0]["tasks"], json!([last_finished]));
    let run1 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // Finish a 27th task (past the 25-item MCP task_list default page) and verify the next
    // Goal claim names it directly.
    t.advance(TimeDelta::seconds(10));
    let t27 = t.task(WORKER, "many", "Task 27").await;
    assert_eq!(t.claim(WORKER, &t27).await.0, 200);
    assert_eq!(t.done(WORKER, &t27, check(0)).await.0.as_u16(), 200);

    // Confirm a default 25-item done list omits t27 (it starts at many-1..many-25).
    let listed = t
        .ok(
            "GET",
            "/v1/tasks?board=many&status=done&limit=25",
            None,
            None,
        )
        .await;
    let listed_ids: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["id"].as_str().unwrap())
        .collect();
    assert_eq!(listed_ids.len(), 25);
    assert!(!listed_ids.contains(&t27.as_str()));

    let (s, r2) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{r2}");
    assert_eq!(r2["claimed"][0]["run"]["kind"], "goal");
    assert_eq!(r2["claimed"][0]["task_id"], t27);
    assert_eq!(r2["claimed"][0]["tasks"], json!([t27]));
}

#[tokio::test]
async fn strict_economic_bands_priority_rank_wsjf_and_age_cap() {
    let t = T::new();
    let tok = create_device(&t, "mac-econ").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "econ", &[REPO], 4).await;

    // 1. Old P3 task (30 days old!) vs fresh P1 and P2 tasks: strict non-overlapping priority
    //    bands MUST pick P1 > P2 > P3, and age MUST stay <= 8.0!
    let old_p3 = t
        .task_with(
            WORKER,
            json!({ "board": "econ", "title": "Ancient P3", "priority": "p3", "size": "xs" }),
        )
        .await;
    t.advance(TimeDelta::days(30));
    let fresh_p2 = t
        .task_with(
            WORKER,
            json!({ "board": "econ", "title": "Fresh P2", "priority": "p2", "size": "l" }),
        )
        .await;
    let p3_blocker = t
        .task_with(
            WORKER,
            json!({ "board": "econ", "title": "P3 blocker of P1", "priority": "p3", "size": "l" }),
        )
        .await;
    let _p1_dep = t
        .task_with(
            WORKER,
            json!({
                "board": "econ",
                "title": "Blocked P1 dependent",
                "priority": "p1",
                "blockers": [p3_blocker]
            }),
        )
        .await;

    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-econ",
            "free_units": 12,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 3
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let claimed = r["claimed"].as_array().unwrap();
    let ids: Vec<&str> = claimed
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    // P3 blocker inherits effective_priority=P1 -> wins 1st; fresh P2 -> 2nd; 30d old P3 -> 3rd!
    assert_eq!(
        ids,
        [p3_blocker.as_str(), fresh_p2.as_str(), old_p3.as_str()]
    );
    assert!(
        claimed[2]["score_breakdown"]["age"].as_f64().unwrap() <= 8.0,
        "age must be strictly capped at <= 8.0: {}",
        claimed[2]["score_breakdown"]
    );

    // 2. Explicit Frontier rank (`rank=1 > rank=2 > unranked`) beats 30d age and WSJF, and
    //    among unranked same-priority tasks `xs > s > m > l`. Use a second repo so `econ`'s
    //    3 active `repo:<REPO>:write` locks don't cap `wsjf`'s 4 concurrent claims.
    const REPO2: &str = "github.com/example/repo-wsjf";
    autopilot_board(&t, "wsjf", &[REPO2], 4).await;
    let old_unranked_xs = t
        .task_with(
            WORKER,
            json!({ "board": "wsjf", "title": "Old unranked XS", "priority": "p2", "size": "xs" }),
        )
        .await;
    t.advance(TimeDelta::days(30));
    let ranked_2 = t
        .task_with(
            WORKER,
            json!({ "board": "wsjf", "title": "Rank 2", "priority": "p2", "rank": 2, "size": "l" }),
        )
        .await;
    let ranked_1 = t
        .task_with(
            WORKER,
            json!({ "board": "wsjf", "title": "Rank 1", "priority": "p2", "rank": 1, "size": "l" }),
        )
        .await;
    let unranked_l = t
        .task_with(
            WORKER,
            json!({ "board": "wsjf", "title": "Unranked L", "priority": "p2", "size": "l" }),
        )
        .await;

    let (s, r2) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-econ",
            "free_units": 16,
            "runners": ["acp"],
            "repos": [REPO, REPO2],
            "supported_kinds": ["worker"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{r2}");
    let ids2: Vec<&str> = r2["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids2,
        [
            ranked_1.as_str(),
            ranked_2.as_str(),
            old_unranked_xs.as_str(),
            unranked_l.as_str()
        ]
    );
}

#[tokio::test]
async fn intake_ordering_sorts_verdict_and_triage_by_priority_and_reports_before_slicing() {
    let t = T::new();
    let tok = create_device(&t, "mac-intake").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "intake", &[REPO], 2).await;
    // Disable daily `curate` on `intake` so all proposals enter immediate Verdict batching
    // and we can verify priority/report sorting before the 5-item slice.
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/intake",
            Some(json!({ "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // Seed 6 older P3 proposals, then 1 newer P1 proposal -> P1 MUST be inside the first 5!
    for i in 0..6 {
        t.task_with(
            WORKER,
            json!({
                "board": "intake",
                "title": format!("Old P3 proposal {i}"),
                "body": "Proposal: minor tweak",
                "priority": "p3"
            }),
        )
        .await;
    }
    t.advance(TimeDelta::minutes(5));
    let urgent_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "intake",
                "title": "Urgent P1 proposal",
                "body": "Proposal: fix outage",
                "priority": "p1"
            }),
        )
        .await;

    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-intake",
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["verdict"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let tasks: Vec<&str> = r["claimed"][0]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(tasks.len(), 5);
    assert_eq!(
        tasks[0], urgent_prop,
        "P1 proposal must lead verdict batch: {tasks:?}"
    );

    // Cooling an open proposal excludes it from Verdict dispatch!
    autopilot_board(&t, "coldprop", &[REPO], 2).await;
    let cold_p = t
        .task_with(
            WORKER,
            json!({ "board": "coldprop", "title": "Cold proposal", "body": "Proposal: later" }),
        )
        .await;
    assert_eq!(
        t.patch(WORKER, &cold_p, json!({ "cooled": true })).await.0,
        200
    );
    let (s, rc) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-intake",
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["verdict"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{rc}");
    assert!(
        rc["claimed"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["board"] != "coldprop"),
        "cooled proposal must not be dispatched for Verdict: {rc}"
    );

    // Seed 6 older single-report feedback items, then 1 newer multi-report feedback item ->
    // high-report item MUST lead the first 5-item triage batch!
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({
            "slug": "board-feedback",
            "title": "Feedback",
            "goal": "Triage",
            "autopilot": true,
            "repos": [REPO]
        })),
    )
    .await;
    for i in 0..6 {
        t.ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({
                "about": format!("tool-{i}"),
                "text": format!("Minor friction {i}")
            })),
        )
        .await;
    }
    t.advance(TimeDelta::minutes(5));
    let hot = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Frequent crash on startup" })),
        )
        .await;
    let hot_id = hot["task"]["id"].as_str().unwrap().to_owned();
    // Add 2 more reports on the same signature so report_count = 3.
    t.ok(
        "POST",
        "/v1/feedback",
        Some(REVIEWER),
        Some(json!({ "about": "board", "text": "Frequent crash on startup" })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/feedback",
        Some(WORKER),
        Some(json!({ "about": "board", "text": "Frequent crash on startup" })),
    )
    .await;

    let (s, rt) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-intake",
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["triage"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{rt}");
    let t_ids: Vec<&str> = rt["claimed"][0]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(t_ids.len(), 5);
    assert_eq!(
        t_ids[0], hot_id,
        "multi-report item must lead triage batch: {t_ids:?}"
    );
}

#[tokio::test]
async fn review_readiness_gate_waits_for_owner_idle_and_pr_or_fallback_grace() {
    let t = T::new();
    let tok = create_device(&t, "mac-revgate").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "rg", &[REPO], 2).await;

    let task_id = t.task(WORKER, "rg", "Needs PR before review").await;
    assert_eq!(t.claim(WORKER, &task_id).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    let claim_rev = || {
        json!({
            "device": "mac-revgate",
            "free_units": 4,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["review"]
        })
    };

    // 1. Owner is still `running` and no PR note -> held (empty claim).
    let (s, r) = claim_as(&t, &tok, claim_rev()).await;
    assert_eq!(s, 200, "{r}");
    assert!(r["claimed"].as_array().unwrap().is_empty(), "{r}");

    // 2. Owner goes `idle`, still NO PR note and < 15m elapsed -> still held!
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "idle" })),
    )
    .await;
    let (s, r) = claim_as(&t, &tok, claim_rev()).await;
    assert_eq!(s, 200, "{r}");
    assert!(r["claimed"].as_array().unwrap().is_empty(), "{r}");

    // 3. After 15m fallback grace with idle owner -> Review IS admitted even without PR note!
    t.advance(TimeDelta::minutes(15));
    let (s, r) = claim_as(&t, &tok, claim_rev()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["task_id"], task_id);

    // 4. Separate task: owner running + PR URL note -> STILL held while owner runs,
    //    then immediately admitted once owner goes idle!
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "running" })),
    )
    .await;
    let t2 = t.task(WORKER, "rg", "Has PR while running").await;
    assert_eq!(t.claim(WORKER, &t2).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &t2, json!({ "status": "review" })).await.0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{t2}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Opened [PR #42](https://github.com/example/repo/pull/42)"
        })),
    )
    .await;
    // Note call marks WORKER running via touch_agent -> held while running.
    let (s, r) = claim_as(&t, &tok, claim_rev()).await;
    assert_eq!(s, 200, "{r}");
    assert!(r["claimed"].as_array().unwrap().is_empty(), "{r}");

    // Worker goes idle -> immediately ready for Review without waiting 15m!
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "idle" })),
    )
    .await;
    let (s, r) = claim_as(&t, &tok, claim_rev()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"][0]["task_id"], t2);
}

#[tokio::test]
async fn leased_file_overlap_holds_worker_until_lease_releases() {
    let t = T::new();
    let tok = create_device(&t, "mac-overlap").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "ov", &[REPO], 4).await;

    // Active `doing` task leasing `crates/board-server/src/ops/dispatch.rs`.
    let active = t.task(WORKER, "ov", "Active refactor").await;
    assert_eq!(t.claim(WORKER, &active).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "task": active,
            "repo": REPO,
            "globs": ["crates/board-server/src/ops/dispatch.rs"]
        })),
    )
    .await;

    // Overlapping P1 task mentioning the leased file with `./` prefix vs disjoint P2 task.
    let overlapping = t
        .task_with(
            WORKER,
            json!({
                "board": "ov",
                "title": "Touch dispatch.rs too",
                "body": "Edit `./crates/board-server/src/ops/dispatch.rs` scoring",
                "priority": "p1"
            }),
        )
        .await;
    let disjoint = t
        .task_with(
            WORKER,
            json!({
                "board": "ov",
                "title": "Touch render.rs",
                "body": "Edit `crates/board/src/render.rs` formatting",
                "priority": "p2"
            }),
        )
        .await;

    // Overlapping P1 is held with `lease_overlap`, so disjoint P2 is dispatched instead!
    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-overlap",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1, "{r}");
    assert_eq!(r["claimed"][0]["task_id"], disjoint);
    assert_eq!(r["holds_summary"][0]["reason"], "lease_overlap");

    // Once `active` finishes (releasing its leases), `overlapping` is immediately claimed!
    assert_eq!(t.done(WORKER, &active, check(0)).await.0.as_u16(), 200);
    let (s, r2) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-overlap",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r2}");
    assert_eq!(r2["claimed"][0]["task_id"], overlapping);
}

#[tokio::test]
async fn merge_exponential_backoff_and_skip_run_outcomes_on_deferred_noop() {
    let t = T::new();
    let tok = create_device(&t, "mac-mbo").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "mbo", &[REPO], 2).await;

    let task_id = make_reviewed_task(
        &t,
        "mbo",
        "Pending CI merge",
        Some("review: pass. LGTM.\npr: https://github.com/example/repo/pull/9"),
    )
    .await;

    let claim_merge = || {
        json!({
            "device": "mac-mbo",
            "free_units": 4,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["merge"]
        })
    };

    // 1st generic deferred -> 60s cooldown, ZERO run_outcomes rows written!
    let (s, r1) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{r1}");
    let m1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m1}"),
            None,
            Some(json!({ "state": "succeeded", "outcome": { "status": "deferred", "reason": "checks still pending" } })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM run_outcomes WHERE run_id = '{m1}'"
        )),
        0,
        "deferred merge must not write a run_outcomes row"
    );

    t.advance(TimeDelta::seconds(59));
    assert!(
        claim_as(&t, &tok, claim_merge()).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    t.advance(TimeDelta::seconds(1));

    // 2nd consecutive generic deferred -> 180s cooldown!
    let (s, r2) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{r2}");
    let m2 = r2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m2}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m2}"),
            None,
            Some(json!({ "state": "succeeded", "outcome": { "status": "noop", "reason": "waiting on merge queue" } })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM run_outcomes WHERE run_id = '{m2}'"
        )),
        0,
        "noop merge must not write a run_outcomes row"
    );

    t.advance(TimeDelta::seconds(179));
    assert!(
        claim_as(&t, &tok, claim_merge()).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "2nd generic deferred must hold for 180s"
    );
    t.advance(TimeDelta::seconds(1));

    // 3rd consecutive generic deferred -> 300s cooldown!
    let (s, r3) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{r3}");
    let m3 = r3["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m3}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m3}"),
            None,
            Some(json!({ "state": "succeeded", "outcome": { "status": "deferred", "reason": "checks still pending" } })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(299));
    assert!(
        claim_as(&t, &tok, claim_merge()).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "3rd generic deferred must hold for 300s"
    );
    t.advance(TimeDelta::seconds(1));
    let (s, r4) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{r4}");
    assert_eq!(r4["claimed"][0]["task_id"], task_id);
}

#[tokio::test]
async fn lazy_proposal_admission_quarantines_p2_p3_and_fast_lanes_p1_user_and_high_report_proposals()
 {
    let t = T::new();
    let tok = create_device(&t, "mac-lazy").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "lazy", &[REPO], 2).await;

    let claim_verdict = || {
        json!({
            "device": "mac-lazy",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["verdict"],
            "max_claims": 4
        })
    };

    // 1. Normal P2 and P3 agent proposals wait quietly in Proposals at 0 LLM cost (no Verdict).
    let _p2_agent = t
        .task_with(
            WORKER,
            json!({
                "board": "lazy",
                "title": "Routine agent P2 proposal",
                "body": "Proposal: nice-to-have cleanup",
                "priority": "p2"
            }),
        )
        .await;
    let _p3_agent = t
        .task_with(
            WORKER,
            json!({
                "board": "lazy",
                "title": "Routine agent P3 proposal",
                "body": "Proposal: minor refactor",
                "priority": "p3"
            }),
        )
        .await;
    t.advance(TimeDelta::minutes(5));
    let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r}");
    assert!(
        r["claimed"].as_array().unwrap().is_empty(),
        "routine P2/P3 agent proposals must wait for Curate, not wake Verdict: {r}"
    );

    // 2. Fast-lane P1 proposal dispatches Verdict immediately (even with title-only Proposal:
    //    or explicit proposal=true and body starting with Problem:)!
    let p1_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "lazy",
                "title": "Proposal: Urgent P1 outage fix",
                "body": "Problem: fix outage without body prefix",
                "priority": "p1"
            }),
        )
        .await;
    let p1_explicit = t
        .task_with(
            WORKER,
            json!({
                "board": "lazy",
                "title": "Explicit P1 typed proposal",
                "body": "Problem: no prefix anywhere",
                "priority": "p1",
                "proposal": true
            }),
        )
        .await;
    let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1, "{r}");
    assert_eq!(r["claimed"][0]["tasks"], json!([p1_prop, p1_explicit]));
    // Finish the P1 verdict run so the verdict lock clears.
    let v_id = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    for state in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{v_id}"),
                None,
                Some(json!({ "state": state })),
            )
            .await
            .0,
            200
        );
    }
    for accepted_id in [&p1_prop, &p1_explicit] {
        t.ok(
            "POST",
            &format!("/v1/tasks/{accepted_id}/notes"),
            Some(REVIEWER),
            Some(json!({ "agent": REVIEWER, "kind": "decision", "text": "verdict: accept" })),
        )
        .await;
        assert_eq!(
            t.patch(REVIEWER, accepted_id, json!({ "auto": true }))
                .await
                .0,
            200
        );
    }

    // 3. Fast-lane `origin = user` proposal dispatches Verdict (past debounce window)!
    let user_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "lazy",
                "title": "User-origin proposal",
                "body": "Proposal: operator idea",
                "priority": "p2",
                "origin": "user"
            }),
        )
        .await;
    t.advance(TimeDelta::seconds(95));
    let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1, "{r}");
    assert_eq!(r["claimed"][0]["tasks"], json!([user_prop]));
    let v2 = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    for state in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{v2}"),
                None,
                Some(json!({ "state": state })),
            )
            .await
            .0,
            200
        );
    }
    t.ok(
        "POST",
        &format!("/v1/tasks/{user_prop}/notes"),
        Some(REVIEWER),
        Some(json!({ "agent": REVIEWER, "kind": "decision", "text": "verdict: accept" })),
    )
    .await;
    assert_eq!(
        t.patch(REVIEWER, &user_prop, json!({ "auto": true }))
            .await
            .0,
        200
    );

    // 4. Fast-lane `report_count >= 3` proposal dispatches Verdict immediately!
    let rep_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "lazy",
                "title": "High-report proposal",
                "body": "Proposal: repeated pain point",
                "priority": "p2"
            }),
        )
        .await;
    let fb_id = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "signature": "sig-high-rep", "text": "Repeated failure\ndetails" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for _ in 0..2 {
        t.ok(
            "POST",
            "/v1/feedback",
            Some(REVIEWER),
            Some(json!({ "about": "board", "signature": "sig-high-rep", "text": "Repeated failure\nagain" })),
        )
        .await;
    }
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/feedback/{fb_id}/resolve"),
            Some(json!({ "kind": "routed", "task": rep_prop })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.advance(TimeDelta::seconds(95));
    let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1, "{r}");
    assert_eq!(r["claimed"][0]["tasks"], json!([rep_prop]));
}

#[tokio::test]
async fn curate_run_kind_enumerates_on_cadence_and_frontier_refill_and_grants_coordinator_rights() {
    let t = T::new();
    let tok = create_device(&t, "mac-curate").await;
    let curate_agent = "antigravity:curate-1";
    t.register(WORKER, Some(REPO), None).await;
    t.register(curate_agent, Some(REPO), None).await;
    autopilot_board(&t, "proj", &[REPO], 2).await;

    let claim_curate = || {
        json!({
            "device": "mac-curate",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["curate"],
            "max_claims": 2
        })
    };

    // Empty board -> no Curate.
    let (s, r) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r}");
    assert!(r["claimed"].as_array().unwrap().is_empty(), "{r}");

    // Add a lazy P2 proposal -> Curate enumerates with cost_units = 2 and lock `curate:proj`.
    let prop = t
        .task_with(
            WORKER,
            json!({
                "board": "proj",
                "title": "Lazy proposal for curate",
                "body": "Proposal: optimize query",
                "priority": "p2"
            }),
        )
        .await;
    let (s, r) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 1, "{r}");
    assert_eq!(r["claimed"][0]["run"]["kind"], "curate");
    assert_eq!(r["claimed"][0]["run"]["cost_units"], 2);
    let run_id = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // Only 1 Curate at a time per board.
    let (s, r_dup) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_dup}");
    assert!(r_dup["claimed"].as_array().unwrap().is_empty(), "{r_dup}");

    // Transition Curate run to running with `curate_agent`: verify LIVE_RUN_RIGHTS grants
    // coordinator rights to accept proposals (`auto = true`), set size/priority/rank, and
    // drop obsolete tasks without holding a board coordinator lease!
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": curate_agent })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop}/notes"),
        Some(curate_agent),
        Some(
            json!({ "agent": curate_agent, "kind": "decision", "text": "verdict: accept, size S" }),
        ),
    )
    .await;
    let (s, accepted) = t
        .patch(
            curate_agent,
            &prop,
            json!({ "auto": true, "size": "s", "priority": "p2" }),
        )
        .await;
    assert_eq!(
        s, 200,
        "curate judge must have rights to accept proposal: {accepted}"
    );
    assert_eq!(accepted["auto"], true);
    assert_eq!(accepted["size"], "s");

    // Finish Curate run -> with no new task changes, even past 1h cooldown Curate must NOT
    // loop hourly (it waits for daily cadence or a real board task change).
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(65));
    let (s, r_no_loop) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_no_loop}");
    assert!(
        r_no_loop["claimed"].as_array().unwrap().is_empty(),
        "unchanged board must NOT trigger hourly Curate loops: {r_no_loop}"
    );

    // Once a new unranked ready task arrives (changing board tasks past the 1h cooldown),
    // frontier refill triggers cleanly!
    let _extra = t.task(WORKER, "proj", "Second unranked ready task").await;
    let (s, r_refill) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_refill}");
    assert_eq!(
        r_refill["claimed"].as_array().unwrap().len(),
        1,
        "{r_refill}"
    );
    assert_eq!(r_refill["claimed"][0]["run"]["kind"], "curate");
    let run2 = r_refill["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for state in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{run2}"),
                None,
                Some(json!({ "state": state })),
            )
            .await
            .0,
            200
        );
    }

    // Within 1h cooldown even after a new task arrives, Curate waits out the cooldown.
    let _extra2 = t.task(WORKER, "proj", "Third unranked ready task").await;
    t.advance(TimeDelta::minutes(30));
    let (s, r_cool) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_cool}");
    assert!(
        r_cool["claimed"].as_array().unwrap().is_empty(),
        "curate must respect 1h frontier-refill cooldown: {r_cool}"
    );

    // Lazy p2/p3 proposals waiting for Curate must NOT block `RunKind::Goal` on an otherwise
    // idle board.
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/boards/proj",
            Some(json!({ "goal": "Ship epic 3 cleanly" }))
        )
        .await
        .0
        .as_u16(),
        200
    );
    let _lazy_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "proj",
                "title": "Waiting p3 proposal",
                "body": "Proposal: low priority cleanup",
                "priority": "p3"
            }),
        )
        .await;
    // Complete all ready auto tasks on `proj` so the board is idle except for `_lazy_prop`.
    for tid in [&prop, &_extra, &_extra2] {
        let (s, body) = t
            .patch(
                WORKER,
                tid,
                json!({ "status": "dropped", "reason": "test cleanup" }),
            )
            .await;
        assert_eq!(s, 200, "{body}");
    }
    let done_task = t.task(WORKER, "proj", "Finished goal trigger").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{done_task}/claim"),
        Some(WORKER),
        Some(json!({ "agent": WORKER })),
    )
    .await;
    let ver = t.get_task(&done_task).await["version"].as_i64().unwrap();
    t.ok(
        "POST",
        &format!("/v1/tasks/{done_task}/done"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "version": ver,
            "evidence": [{ "kind": "artifact", "value": "shipped" }]
        })),
    )
    .await;
    let (s, r_goal) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-curate",
            "free_units": 8,
            "runners": ["acp", "t3"],
            "repos": [REPO],
            "supported_kinds": ["goal"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{r_goal}");
    assert_eq!(
        r_goal["claimed"].as_array().unwrap().len(),
        1,
        "lazy Curate-deferred proposals must not block Goal reviews: {r_goal}"
    );
    assert_eq!(r_goal["claimed"][0]["run"]["kind"], "goal");

    // Disabling curate (`curate_every_secs = 0`) stops Curate enumeration completely.
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/proj",
            Some(json!({ "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.advance(TimeDelta::hours(25));
    let (s, r_off) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_off}");
    assert!(r_off["claimed"].as_array().unwrap().is_empty(), "{r_off}");
}

#[tokio::test]
async fn curate_idle_board_wakes_on_new_or_updated_proposal_and_avoids_hourly_loop() {
    let t = T::new();
    let tok = create_device(&t, "mac-curate-idle").await;
    let curate_agent = "antigravity:curate-idle";
    t.register(WORKER, Some(REPO), None).await;
    t.register(curate_agent, Some(REPO), None).await;
    autopilot_board(&t, "idle-proj", &[REPO], 2).await;

    let claim_curate = || {
        json!({
            "device": "mac-curate-idle",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["curate"],
            "max_claims": 1
        })
    };

    // 1. Seed one pending P2 proposal on an idle board (`ready_auto == 0`), run initial Curate,
    //    and intentionally leave the proposal untouched.
    let prop1 = t
        .task_with(
            WORKER,
            json!({
                "board": "idle-proj",
                "title": "Proposal: initial deferred idea",
                "body": "Proposal: keep pending for now",
                "priority": "p2"
            }),
        )
        .await;
    let (s, r1) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r1}");
    assert_eq!(r1["claimed"].as_array().unwrap().len(), 1, "{r1}");
    let run1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running", "agent_id": curate_agent })),
        )
        .await
        .0,
        200
    );
    // Adding a note explaining why the proposal stays pending must NOT cause an hourly loop.
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop1}/notes"),
        Some(curate_agent),
        Some(json!({ "agent": curate_agent, "kind": "note", "text": "leaving pending for now" })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 2. Past the 1h cooldown with no proposal creation/update, Curate must NOT loop hourly.
    t.advance(TimeDelta::minutes(65));
    let (s, r_no_loop) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_no_loop}");
    assert!(
        r_no_loop["claimed"].as_array().unwrap().is_empty(),
        "untouched pending proposal must not re-trigger Curate hourly: {r_no_loop}"
    );

    // 3. Unrelated non-proposal task activity (completing a ready task) must NOT spuriously
    //    re-trigger Curate for the untouched proposal once the board drains back to ready_auto=0.
    let done_task = t.task(WORKER, "idle-proj", "Unrelated work item").await;
    assert_eq!(t.claim(WORKER, &done_task).await.0, 200);
    assert_eq!(t.done(WORKER, &done_task, check(0)).await.0.as_u16(), 200);
    let (s, r_unrelated) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_unrelated}");
    assert!(
        r_unrelated["claimed"].as_array().unwrap().is_empty(),
        "unrelated task completion must not wake Curate for untouched proposals: {r_unrelated}"
    );

    // 4. Filing a new P2 proposal on the idle board past the 1h cooldown wakes Curate early
    //    instead of waiting 24h.
    let prop2 = t
        .task_with(
            WORKER,
            json!({
                "board": "idle-proj",
                "title": "Proposal: goal review follow-up",
                "body": "Proposal: new work filed while idle",
                "priority": "p2"
            }),
        )
        .await;
    let (s, r2) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r2}");
    assert_eq!(
        r2["claimed"].as_array().unwrap().len(),
        1,
        "new pending proposal on idle board past 1h cooldown must wake Curate: {r2}"
    );
    assert_eq!(r2["claimed"][0]["run"]["kind"], "curate");
    let run2 = r2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    for state in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{run2}"),
                None,
                Some(json!({ "state": state })),
            )
            .await
            .0,
            200
        );
    }

    // 5. Updating an existing pending proposal immediately after Curate succeeds (same frozen
    //    clock ms) still respects the 1h cooldown, then wakes Curate once the cooldown passes.
    let (s, updated) = t
        .patch(
            WORKER,
            &prop2,
            json!({ "body": "Proposal: updated scope with benchmark evidence" }),
        )
        .await;
    assert_eq!(s, 200, "{updated}");
    t.advance(TimeDelta::minutes(30));
    let (s, r_cool) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_cool}");
    assert!(
        r_cool["claimed"].as_array().unwrap().is_empty(),
        "idle proposal wake-up must respect 1h cooldown: {r_cool}"
    );
    t.advance(TimeDelta::minutes(35));
    let (s, r3) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r3}");
    assert_eq!(
        r3["claimed"].as_array().unwrap().len(),
        1,
        "updated pending proposal must wake Curate after 1h cooldown: {r3}"
    );
    let run3 = r3["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    for state in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{run3}"),
                None,
                Some(json!({ "state": state })),
            )
            .await
            .0,
            200
        );
    }

    // 6. When `ready_auto >= 1` (board is NOT idle), a newly-added P2 proposal does NOT trigger
    //    early Curate (only daily cadence or frontier refill with >=2 ready tasks).
    let _ready_work = t.task(WORKER, "idle-proj", "Active ready auto task").await;
    t.advance(TimeDelta::minutes(65));
    let _prop3 = t
        .task_with(
            WORKER,
            json!({
                "board": "idle-proj",
                "title": "Proposal: queued while worker backlog non-empty",
                "body": "Proposal: routine p2 while ready_auto == 1",
                "priority": "p2"
            }),
        )
        .await;
    let (s, r_not_idle) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_not_idle}");
    assert!(
        r_not_idle["claimed"].as_array().unwrap().is_empty(),
        "non-idle board (ready_auto=1) must not trigger idle proposal Curate: {r_not_idle}"
    );

    // 7. After the full 24h daily cadence, normal daily Curate still triggers.
    t.advance(TimeDelta::hours(24));
    let (s, r_daily) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_daily}");
    assert_eq!(r_daily["claimed"].as_array().unwrap().len(), 1, "{r_daily}");
}

#[tokio::test]
async fn curate_idle_board_overflow_proposals_follow_up_and_anti_loop() {
    let t = T::new();
    let tok = create_device(&t, "mac-curate-overflow").await;
    let curate_agent = "antigravity:curate-overflow";
    t.register(WORKER, Some(REPO), None).await;
    t.register(curate_agent, Some(REPO), None).await;
    autopilot_board(&t, "overflow-proj", &[REPO], 2).await;

    let claim_curate = || {
        json!({
            "device": "mac-curate-overflow",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["curate"],
            "max_claims": 1
        })
    };

    // Seed 18 pending P2 proposals (> MAX_CURATE_PROPOSALS = 15) with ready_auto == 0.
    let mut props = Vec::new();
    for i in 1..=18 {
        let id = t
            .task_with(
                WORKER,
                json!({
                    "board": "overflow-proj",
                    "title": format!("Proposal: backlog item {i}"),
                    "body": format!("Proposal: overflow test item {i}"),
                    "priority": "p2"
                }),
            )
            .await;
        props.push(id);
    }

    // 1. Pass 1 claims Curate, drops 1 proposal (leaving 17 > 15 pending, none touched after
    //    Run 1 ends), and succeeds.
    let (s, r1) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r1}");
    assert_eq!(r1["claimed"].as_array().unwrap().len(), 1, "{r1}");
    let run1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running", "agent_id": curate_agent })),
        )
        .await
        .0,
        200
    );
    let (s, dropped) = t
        .patch(
            curate_agent,
            &props[0],
            json!({ "status": "dropped", "reason": "duplicate" }),
        )
        .await;
    assert_eq!(s, 200, "{dropped}");
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 2. Within 1h cooldown, overflow follow-up waits.
    t.advance(TimeDelta::minutes(30));
    let (s, r_cool) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_cool}");
    assert!(
        r_cool["claimed"].as_array().unwrap().is_empty(),
        "overflow Curate follow-up must respect 1h cooldown: {r_cool}"
    );

    // 3. Past 1h cooldown, productive pass leaving 17 > 15 pending proposals triggers pass 2.
    t.advance(TimeDelta::minutes(35));
    let (s, r2) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r2}");
    assert_eq!(
        r2["claimed"].as_array().unwrap().len(),
        1,
        "overflow (> MAX_CURATE_PROPOSALS) after productive pass must trigger follow-up: {r2}"
    );
    let run2 = r2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "running", "agent_id": curate_agent })),
        )
        .await
        .0,
        200
    );
    // Pass 2 intentionally leaves all 17 pending proposals untouched (a plain note only).
    t.ok(
        "POST",
        &format!("/v1/tasks/{}/notes", props[1]),
        Some(curate_agent),
        Some(json!({ "agent": curate_agent, "kind": "note", "text": "deferring batch" })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 4. Past another 1h cooldown, because pass 2 left all proposals untouched, Curate MUST NOT
    //    loop hourly even though pending_proposals (17) still exceeds MAX_CURATE_PROPOSALS (15).
    t.advance(TimeDelta::minutes(65));
    let (s, r_no_loop) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_no_loop}");
    assert!(
        r_no_loop["claimed"].as_array().unwrap().is_empty(),
        "overflow board left untouched by Curate must NOT loop hourly: {r_no_loop}"
    );

    // 5. Updating a proposal wakes pass 3; dropping 2 proposals brings pending_proposals to
    //    exactly 15 (== MAX_CURATE_PROPOSALS), after which no overflow follow-up fires.
    let (s, updated) = t
        .patch(
            WORKER,
            &props[2],
            json!({ "body": "Proposal: refreshed details" }),
        )
        .await;
    assert_eq!(s, 200, "{updated}");
    let (s, r3) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r3}");
    assert_eq!(r3["claimed"].as_array().unwrap().len(), 1, "{r3}");
    let run3 = r3["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3}"),
            None,
            Some(json!({ "state": "running", "agent_id": curate_agent })),
        )
        .await
        .0,
        200
    );
    for idx in [1usize, 2usize] {
        let (s, body) = t
            .patch(
                curate_agent,
                &props[idx],
                json!({ "status": "dropped", "reason": "pruned" }),
            )
            .await;
        assert_eq!(s, 200, "{body}");
    }
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(65));
    let (s, r_at_cap) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_at_cap}");
    assert!(
        r_at_cap["claimed"].as_array().unwrap().is_empty(),
        "at exactly MAX_CURATE_PROPOSALS (15), no overflow follow-up should fire: {r_at_cap}"
    );
}

#[tokio::test]
async fn curate_idle_board_defers_fast_lane_to_verdict_catches_mid_run_proposals_and_ignores_unrelated_overflow_churn()
 {
    let t = T::new();
    let tok = create_device(&t, "mac-curate-edge").await;
    let curate_agent = "antigravity:curate-edge";
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(curate_agent, Some(REPO), None).await;
    autopilot_board(&t, "edge-proj", &[REPO], 2).await;

    let claim_curate = || {
        json!({
            "device": "mac-curate-edge",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["curate"],
            "max_claims": 1
        })
    };

    // 1. Mid-run proposal arrival vs Curate's own edit during execution:
    //    Seed 1 proposal, start Curate Run 1 at T0, have Curate itself tweak `prop1` at T0+10s,
    //    finish at T0+60s -> must NOT loop hourly.
    let prop1 = t
        .task_with(
            WORKER,
            json!({
                "board": "edge-proj",
                "title": "Proposal: initial item",
                "body": "Proposal: stays pending",
                "priority": "p2"
            }),
        )
        .await;
    let (s, r1) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r1}");
    let run1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running", "agent_id": curate_agent })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(10));
    let (s, self_edit) = t
        .patch(curate_agent, &prop1, json!({ "priority": "p3" }))
        .await;
    assert_eq!(s, 200, "{self_edit}");
    t.advance(TimeDelta::seconds(50));
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(65));
    let (s, r_no_self_loop) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r_no_self_loop}");
    assert!(
        r_no_self_loop["claimed"].as_array().unwrap().is_empty(),
        "Curate's own edit to a pending proposal during its run must not loop hourly: {r_no_self_loop}"
    );

    // 2. Fast-lane P1 proposal on an idle board (`verdict_judges = true`) past 1h cooldown:
    //    claiming `["verdict", "curate"]` with `max_claims = 2` must dispatch ONLY `verdict`
    //    (not `curate` concurrently on the same fast-lane proposal).
    let p1_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "edge-proj",
                "title": "Proposal: urgent P1 fix",
                "body": "Proposal: fast-lane P1 for verdict",
                "priority": "p1"
            }),
        )
        .await;
    let (s, r_both) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-curate-edge",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["verdict", "curate"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{r_both}");
    let claimed = r_both["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "fast-lane P1 proposal must dispatch only Verdict, not concurrent Curate: {r_both}"
    );
    assert_eq!(claimed[0]["run"]["kind"], "verdict");
    assert_eq!(claimed[0]["tasks"], json!([p1_prop]));
    let v_run = claimed[0]["run"]["id"].as_str().unwrap().to_owned();
    // Drop the P1 proposal inside Verdict and finish Verdict so the board stays clean for step 3.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{v_run}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    let (s, dropped_p1) = t
        .patch(
            REVIEWER,
            &p1_prop,
            json!({ "status": "dropped", "reason": "handled in verdict" }),
        )
        .await;
    assert_eq!(s, 200, "{dropped_p1}");
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{v_run}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 3. A new lazy P2 proposal filed WHILE a Curate run is already executing (between
    //    `started_at` and `ended_at`) must still wake Curate after the 1h cooldown instead of
    //    being hidden by `ended_at` for 24h.
    let _trigger_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "edge-proj",
                "title": "Proposal: trigger run 2",
                "body": "Proposal: triggers run 2",
                "priority": "p2"
            }),
        )
        .await;
    let (s, r2) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r2}");
    let run2 = r2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "running", "agent_id": curate_agent })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(15));
    let _mid_run_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "edge-proj",
                "title": "Proposal: arrived during Curate run 2",
                "body": "Proposal: missed by run 2 prepack snapshot",
                "priority": "p2"
            }),
        )
        .await;
    t.advance(TimeDelta::seconds(45));
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(65));
    let (s, r3) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{r3}");
    assert_eq!(
        r3["claimed"].as_array().unwrap().len(),
        1,
        "proposal filed while Curate was running must wake Curate after 1h cooldown: {r3}"
    );
    let run3 = r3["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    for state in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{run3}"),
                None,
                Some(json!({ "state": state })),
            )
            .await
            .0,
            200
        );
    }

    // 4. Overflow board (>15 proposals) where Curate leaves all proposals untouched and only
    //    unrelated non-proposal tasks are created/completed or rank-updated must NOT spuriously
    //    trigger Curate.
    autopilot_board(&t, "overflow-quiet", &[REPO], 2).await;
    let mut overflow_props = Vec::new();
    for i in 1..=17 {
        let id = t
            .task_with(
                WORKER,
                json!({
                    "board": "overflow-quiet",
                    "title": format!("Proposal: quiet overflow {i}"),
                    "body": format!("Proposal: untouched item {i}"),
                    "priority": "p2"
                }),
            )
            .await;
        overflow_props.push(id);
    }
    let (s, rq1) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{rq1}");
    assert_eq!(rq1["claimed"][0]["run"]["board"], "overflow-quiet");
    let run_q1 = rq1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_q1}"),
            None,
            Some(json!({ "state": "running", "agent_id": curate_agent })),
        )
        .await
        .0,
        200
    );
    // Rank-only update during Curate without resolving any proposal must NOT count as overflow
    // progress.
    let (s, ranked) = t
        .patch(curate_agent, &overflow_props[0], json!({ "rank": 1 }))
        .await;
    assert_eq!(s, 200, "{ranked}");
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_q1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    // Unrelated non-proposal task created and completed after Curate also must NOT count as
    // overflow proposal progress.
    let unrelated = t
        .task(WORKER, "overflow-quiet", "Unrelated completed task")
        .await;
    assert_eq!(t.claim(WORKER, &unrelated).await.0, 200);
    assert_eq!(t.done(WORKER, &unrelated, check(0)).await.0.as_u16(), 200);
    t.advance(TimeDelta::minutes(65));
    let (s, rq_none) = claim_as(&t, &tok, claim_curate()).await;
    assert_eq!(s, 200, "{rq_none}");
    assert!(
        rq_none["claimed"].as_array().unwrap().is_empty(),
        "rank-only and unrelated task churn must not re-trigger untouched overflow board: {rq_none}"
    );
}

#[tokio::test]
async fn after_merge_standard_upgrade_sh_routes_to_deterministic_merge_and_falls_back_to_llm_review()
 {
    let t = T::new();
    let tok = create_device(&t, "mac-deploy").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "deploy-board", &[REPO], 2).await;

    let task_id = make_reviewed_task(
        &t,
        "deploy-board",
        "Auto-deployable change",
        Some(
            "review: pass. Clean diff.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/400",
        ),
    )
    .await;

    let dispatch_agent = "dispatch:mac-deploy";
    let (s, _) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/agents",
        Some(dispatch_agent),
        Some(json!({
            "id": dispatch_agent,
            "device": "mac-deploy",
            "runtime": "claude",
            "role": "coordinator",
        })),
    )
    .await;
    assert_eq!(s, 200);

    let claim_body = json!({
        "device": "mac-deploy",
        "free_units": 4,
        "runners": ["acp", "deterministic"],
        "capabilities": ["git:cloneable", "deploy:upgrade-conf"],
        "repos": [REPO],
        "supported_kinds": ["review", "merge"],
    });

    // 1. Merge PR and record `AFTER_MERGE_READY_NOTE`.
    let (s, r1) = claim_as(&t, &tok, claim_body.clone()).await;
    assert_eq!(s, 200, "{r1}");
    assert_eq!(r1["claimed"][0]["run"]["kind"], "merge");
    let m1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m1}"),
            None,
            Some(json!({ "state": "running", "agent_id": dispatch_agent })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{task_id}/notes"),
            Some(dispatch_agent),
            Some(json!({
                "agent": dispatch_agent,
                "kind": "note",
                "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/400\ncommit: 0123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes",
            })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m1}"),
            None,
            Some(json!({
                "state": "succeeded",
                "outcome": { "status": "awaiting_after_merge" },
            })),
        )
        .await
        .0,
        200
    );

    // 2. Next claim routes to ZERO-LLM deterministic `RunKind::Merge` (`after-merge-deploy ...`),
    //    NOT an LLM `RunKind::Review`!
    let (s, r2) = claim_as(&t, &tok, claim_body.clone()).await;
    assert_eq!(s, 200, "{r2}");
    assert_eq!(r2["claimed"].as_array().unwrap().len(), 1, "{r2}");
    assert_eq!(r2["claimed"][0]["run"]["kind"], "merge", "{r2}");
    assert_eq!(r2["claimed"][0]["run"]["runner"], "deterministic", "{r2}");
    assert!(
        r2["claimed"][0]["run"]["title"]
            .as_str()
            .unwrap()
            .starts_with("after-merge-deploy "),
        "{r2}"
    );
    let m2 = r2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 3. If deterministic deploy fails and writes the Trail Rule fallback finding note, the
    //    very next claim falls back cleanly to the LLM `RunKind::Review` (`after-merge ...`)!
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m2}"),
            None,
            Some(json!({ "state": "running", "agent_id": dispatch_agent })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{task_id}/notes"),
            Some(dispatch_agent),
            Some(json!({
                "agent": dispatch_agent,
                "kind": "finding",
                "text": "finding: deterministic after-merge deploy failed (exit 1). Falling back to LLM after-merge review judge.",
            })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m2}"),
            None,
            Some(json!({
                "state": "succeeded",
                "outcome": { "status": "fallback_after_merge", "reason": "exit 1" },
            })),
        )
        .await
        .0,
        200
    );

    let (s, r3) = claim_as(&t, &tok, claim_body).await;
    assert_eq!(s, 200, "{r3}");
    assert_eq!(r3["claimed"].as_array().unwrap().len(), 1, "{r3}");
    assert_eq!(r3["claimed"][0]["run"]["kind"], "review", "{r3}");
    assert!(
        r3["claimed"][0]["run"]["title"]
            .as_str()
            .unwrap()
            .starts_with("after-merge "),
        "{r3}"
    );
}

#[tokio::test]
async fn waiting_external_worker_does_not_hold_repo_write_lock_or_starve_dispatch() {
    let t = T::new();
    let tok = create_device(&t, "runner-a").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "dotfiles", &[REPO], 2).await;

    let t1 = t.task(WORKER, "dotfiles", "Blocked on ask").await;
    let t2 = t.task(WORKER, "dotfiles", "Active worker 2").await;
    let t3 = t.task(WORKER, "dotfiles", "Ready worker 3").await;
    let t4 = t.task(WORKER, "dotfiles", "Overflow worker 4").await;

    let write_key = format!("repo:{REPO}:write");

    // 1. Dispatch claims t1 (worker 1) and t2 (worker 2), filling 2/2 write lock slots.
    let (s, c1) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 12,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{c1}");
    let claimed = c1["claimed"].as_array().unwrap();
    assert_eq!(claimed.len(), 2, "{c1}");
    let run1_id = claimed.iter().find(|c| c["task_id"] == t1).unwrap()["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let run2_id = claimed.iter().find(|c| c["task_id"] == t2).unwrap()["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM conflict_locks WHERE key = '{write_key}'"
        )),
        2
    );

    // 2. Worker 1 starts running, claims & blocks t1 on an ask, and enters `waiting_external`.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &t1).await.0, 200);
    t.ok(
        "POST",
        "/v1/asks",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "board": "dotfiles",
            "task": t1,
            "kind": "decision",
            "question": "Proceed?",
            "options": ["Yes", "No"]
        })),
    )
    .await;
    assert_eq!(
        t.patch(
            WORKER,
            &t1,
            json!({ "status": "blocked", "blocked_reason": "waiting on ask" })
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "waiting_external", "lease_ttl_secs": 3600 })),
        )
        .await
        .0,
        200
    );

    // Worker 1's write lock must be released immediately so only run2 holds 1/2.
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM conflict_locks WHERE key = '{write_key}'"
        )),
        1
    );

    // 3. Dispatch must claim t3 cleanly — NOT hold it with `ConflictKey`!
    let (s, c2) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 12,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{c2}");
    let claimed2 = c2["claimed"].as_array().unwrap();
    assert_eq!(
        claimed2.len(),
        1,
        "t3 must claim the freed worker slot: {c2}"
    );
    assert_eq!(claimed2[0]["task_id"], t3);
    assert!(
        !c2.get("holds_summary")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .any(|h| h["reason"] == "conflict_key"),
        "c2 must have no conflict_key holds: {c2}"
    );
    let run3_id = claimed2[0]["run"]["id"].as_str().unwrap().to_owned();

    // A follow-up claim while run2 + run3 occupy 2/2 slots holds t4 on `parallel_tasks`,
    // never `conflict_key`.
    let (s, c_full) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 12,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{c_full}");
    assert!(c_full["claimed"].as_array().unwrap().is_empty(), "{c_full}");
    let full_holds = c_full["holds_summary"].as_array().unwrap();
    assert!(
        full_holds.iter().any(|h| h["reason"] == "parallel_tasks"),
        "t4 should be held by parallel_tasks: {c_full}"
    );
    assert!(
        !full_holds.iter().any(|h| h["reason"] == "conflict_key"),
        "t4 must never be held by conflict_key: {c_full}"
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduler_holds WHERE reason = 'conflict_key'"),
        0
    );

    // 4. Simulate a legacy pre-upgrade `waiting_external` lock row still sitting in SQLite:
    //    complete run3 and park t3 in `review` so a worker slot is free, inject a stale lock
    //    for run1, and verify `POST /v1/dispatch/claim` reconciles it automatically and claims t4!
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &t3).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &t3, json!({ "status": "review" })).await.0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let now_ms = t.state.now().timestamp_millis();
    t.exec(&format!(
        "INSERT INTO conflict_locks (key, run_id, max_holders, acquired_at) \
         VALUES ('{write_key}', '{run1_id}', 2, {now_ms})"
    ));
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM conflict_locks WHERE key = '{write_key}'"
        )),
        2
    );

    let (s, c3) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 12,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{c3}");
    assert_eq!(
        c3["claimed"].as_array().unwrap().len(),
        1,
        "dispatch must reconcile legacy waiting_external write locks and claim t4: {c3}"
    );
    assert_eq!(c3["claimed"][0]["task_id"], t4);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduler_holds WHERE reason = 'conflict_key'"),
        0
    );
    let _ = run2_id;
}

#[tokio::test]
async fn managed_worker_terminal_run_ends_agent_and_unblocks_review_including_sibling_tasks() {
    let t = T::new();
    let tok = create_device(&t, "runner-a").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "rev-gate", &[REPO], 2).await;

    let t1 = t.task(WORKER, "rev-gate", "Primary worker task").await;
    let t2 = t
        .task(WORKER, "rev-gate", "Sibling task parked by same worker")
        .await;

    // Claim t1 as a managed worker.
    let (s, c1) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{c1}");
    let run_id = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    let worker_agent = "t3:mcp:worker-no-stop-hook";
    t.register(worker_agent, Some(REPO), None).await;

    // Bind the managed run to `worker_agent` and transition it to `running`.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": worker_agent })),
        )
        .await
        .0,
        200
    );

    // Worker claims both t1 and t2, leases a file, adds PR notes, and parks both in `review`
    // (without ever firing a Stop hook, matching AGENT_BOARD_HOOKS=off).
    assert_eq!(t.claim(worker_agent, &t1).await.0, 200);
    let _ = t
        .ok(
            "POST",
            "/v1/leases",
            Some(worker_agent),
            Some(
                json!({ "agent": worker_agent, "repo": REPO, "task": t1, "globs": ["src/lib.rs"] }),
            ),
        )
        .await;
    let _ = t
        .ok(
            "POST",
            &format!("/v1/tasks/{t1}/notes"),
            Some(worker_agent),
            Some(json!({ "agent": worker_agent, "kind": "note", "text": "PR: https://github.com/acme/repo/pull/42" })),
        )
        .await;
    assert_eq!(
        t.patch(worker_agent, &t1, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    assert_eq!(t.claim(worker_agent, &t2).await.0, 200);
    let _ = t
        .ok(
            "POST",
            &format!("/v1/tasks/{t2}/notes"),
            Some(worker_agent),
            Some(json!({ "agent": worker_agent, "kind": "note", "text": "PR: https://github.com/acme/repo/pull/42" })),
        )
        .await;
    assert_eq!(
        t.patch(worker_agent, &t2, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    // While the managed worker run is still `running`, `Review` must NOT start.
    let (s, rev_while_running) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["review"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{rev_while_running}");
    assert!(
        rev_while_running["claimed"].as_array().unwrap().is_empty(),
        "review must wait while worker run is still active: {rev_while_running}"
    );

    // Managed worker run finishes (`succeeded`): server must transition `worker_agent` from
    // `running` -> `ended`, release its file leases, and immediately allow `Review` on BOTH
    // t1 (primary) and t2 (sibling).
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{worker_agent}' AND state = 'ended'"
        )),
        1,
        "terminal managed run must mark its agent_id ended"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM leases WHERE agent = '{worker_agent}'"
        )),
        0,
        "terminal managed run must release the ended agent's file leases"
    );
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM events \
             WHERE type = 'agent_state_changed' \
               AND json_extract(payload, '$.cause') = 'managed_run_terminal'"
        ),
        1,
        "must emit Trail Rule agent_state_changed event"
    );

    // Simulate a pre-upgrade legacy stuck row (`agents.state = 'running'` despite terminal run)
    // and confirm BOTH `is_review_ready` (primary + sibling) AND `sweep_expired` handle it.
    t.exec(&format!(
        "UPDATE agents SET state = 'running' WHERE id = '{worker_agent}'"
    ));
    let (s, rev_after) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["review"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{rev_after}");
    assert_eq!(
        rev_after["claimed"].as_array().unwrap().len(),
        2,
        "review must immediately dispatch for both primary and sibling tasks once managed run is terminal: {rev_after}"
    );
    for claimed in rev_after["claimed"].as_array().unwrap() {
        let rid = claimed["run"]["id"].as_str().unwrap();
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{rid}"),
                None,
                Some(json!({ "state": "cancelled" })),
            )
            .await
            .0,
            200
        );
    }
    t.exec(&format!(
        "UPDATE tasks SET status = 'done' WHERE id IN ('{t1}', '{t2}')"
    ));

    // `sweep_expired` must reconcile the legacy `running` agent back to `ended`.
    let swept = t.sweep_runs();
    assert!(swept >= 1, "expected sweep_runs to reconcile stuck agent");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{worker_agent}' AND state = 'ended'"
        )),
        1,
        "sweep_expired must reconcile pre-existing finished managed agents to ended"
    );

    // A managed `t3` worker finishing (`succeeded`) suppresses Stop hooks too: while a
    // delegated child is active it stays `running` and blocks Review; once the delegate ends,
    // Review dispatches immediately and `sweep_runs()` settles the parent `t3` agent to `idle`.
    let t3_task = t.task(WORKER, "rev-gate", "Managed t3 worker task").await;
    let t3_agent = "t3:managed-worker-no-stop";
    t.register(t3_agent, Some(REPO), None).await;
    let (s, t3_run) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": t3_task,
            "kind": "worker",
            "origin": "managed",
            "device": "runner-a",
            "runner": "t3",
            "agent_id": t3_agent,
            "state": "running",
            "lease_ttl_secs": 300
        })),
    )
    .await;
    assert_eq!(s, 200, "{t3_run}");
    let t3_run_id = t3_run["id"].as_str().unwrap();
    assert_eq!(t.claim(t3_agent, &t3_task).await.0, 200);
    let _ = t
        .ok(
            "POST",
            &format!("/v1/tasks/{t3_task}/notes"),
            Some(t3_agent),
            Some(json!({ "agent": t3_agent, "kind": "note", "text": "PR: https://github.com/acme/repo/pull/43" })),
        )
        .await;
    assert_eq!(
        t.patch(t3_agent, &t3_task, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    // Attach a live delegated child thread to `t3_agent`.
    let child_agent = "t3:managed-worker-child";
    t.ok(
        "POST",
        "/v1/agents",
        Some(child_agent),
        Some(json!({
            "id": child_agent,
            "runtime": "antigravity",
            "device": "mac",
            "repo": REPO,
            "native_ids": { "t3_thread": &child_agent[3..], "t3_parent": &t3_agent[3..] }
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{t3_run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    // While the delegated child is live, Review must wait.
    let (s, rev_blocked_by_child) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["review"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{rev_blocked_by_child}");
    assert!(
        rev_blocked_by_child["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "review must wait while delegated child is active: {rev_blocked_by_child}"
    );
    // Once the delegated child ends, Review immediately dispatches for the finished managed t3 task.
    t.ok(
        "POST",
        &format!("/v1/agents/{child_agent}/state"),
        Some(child_agent),
        Some(json!({ "state": "ended" })),
    )
    .await;
    let (s, rev_t3) = claim_as(
        &t,
        &tok,
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["review"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{rev_t3}");
    assert_eq!(
        rev_t3["claimed"].as_array().unwrap().len(),
        1,
        "finished managed t3 worker must admit Review once delegate ends: {rev_t3}"
    );
    assert_eq!(rev_t3["claimed"][0]["task_id"], t3_task);
    // Cancel the claimed review run and verify `sweep_runs()` settles `t3_agent` to `idle`
    // now that its delegated child ended.
    let rev_t3_id = rev_t3["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rev_t3_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    assert!(t.sweep_runs() >= 1);
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{t3_agent}' AND state = 'idle'"
        )),
        1,
        "sweep_runs must settle parent managed t3 agent to idle once delegated child ends"
    );

    // Binding `agent_id` on a terminal transition absorbs any active `run-interactive-*`
    // placeholder so the finished managed ACP agent still transitions to `ended`.
    let late_task = t
        .task(
            WORKER,
            "rev-gate",
            "Late agent_id binding on terminal patch",
        )
        .await;
    let late_agent = "t3:late-bound-acp-worker";
    t.register(late_agent, Some(REPO), None).await;
    let (s, late_run) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": late_task,
            "kind": "worker",
            "origin": "managed",
            "device": "runner-a",
            "runner": "acp",
            "state": "running",
            "lease_ttl_secs": 300
        })),
    )
    .await;
    assert_eq!(s, 200, "{late_run}");
    let late_run_id = late_run["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{late_run_id}"),
            None,
            Some(json!({ "state": "succeeded", "agent_id": late_agent })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{late_agent}' AND state = 'ended'"
        )),
        1,
        "terminal PATCH attaching agent_id must absorb interactive placeholder and end agent"
    );
}

#[tokio::test]
async fn managed_t3_worker_terminal_run_transitions_to_idle_and_releases_leases() {
    let t = T::new();
    let tok = create_device(&t, "runner-a").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "t3-leases", &[REPO], 2).await;

    let task_id = t.task(WORKER, "t3-leases", "Managed t3 worker task").await;
    let t3_agent = "t3:worker-leases";
    t.register(t3_agent, Some(REPO), None).await;
    let (s, run) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": task_id,
            "kind": "worker",
            "origin": "managed",
            "device": "runner-a",
            "runner": "t3",
            "agent_id": t3_agent,
            "state": "running",
            "lease_ttl_secs": 300
        })),
    )
    .await;
    assert_eq!(s, 200, "{run}");
    let run_id = run["id"].as_str().unwrap();
    assert_eq!(t.claim(t3_agent, &task_id).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(t3_agent),
        Some(json!({ "agent": t3_agent, "repo": REPO, "task": task_id, "globs": ["SETUP.md"] })),
    )
    .await;
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM leases WHERE agent = '{t3_agent}'"
        )),
        1
    );

    // Managed t3 run succeeds -> transitions `agents.state` from `running` to `idle` (resumable
    // by `review: changes` wakes, never blocking deterministic merge for `owner_left_secs`),
    // releases file leases, and emits a Trail Rule `agent_state_changed` event.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM leases WHERE agent = '{t3_agent}'"
        )),
        0,
        "finished managed t3 worker must release its file leases"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{t3_agent}' AND state = 'idle'"
        )),
        1,
        "finished managed t3 worker must transition agents.state to 'idle'"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM events \
             WHERE actor = '{t3_agent}' \
               AND type = 'agent_state_changed' \
               AND json_extract(payload, '$.to') = 'idle' \
               AND json_extract(payload, '$.cause') = 'managed_run_terminal'"
        )),
        1,
        "finished managed t3 worker must emit agent_state_changed(to=idle, cause=managed_run_terminal)"
    );

    // Pre-upgrade legacy stuck `running` row with lingering lease (no interactive resume after
    // run finish) is reconciled by `sweep_runs()` to `idle` and its leases are released.
    t.ok(
        "POST",
        "/v1/leases",
        Some(t3_agent),
        Some(json!({ "agent": t3_agent, "repo": REPO, "task": task_id, "globs": ["README.md"] })),
    )
    .await;
    t.exec(&format!(
        "UPDATE agents SET state = 'running' WHERE id = '{t3_agent}'"
    ));
    assert!(t.sweep_runs() >= 1);
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{t3_agent}' AND state = 'idle'"
        )),
        1,
        "sweep_runs must reconcile pre-existing stuck running managed t3 agents to idle"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM leases WHERE agent = '{t3_agent}'"
        )),
        0,
        "sweep_runs must release lingering leases of finished managed t3 workers"
    );

    // If the user/T3 interactively resumes the agent back to `running` AFTER the managed run
    // ended, a subsequent metadata-only PATCH (e.g. transcript_uri) must NOT mask the resume
    // and `sweep_runs()` must NOT clobber it back to `idle`.
    t.ok(
        "POST",
        &format!("/v1/agents/{t3_agent}/state"),
        Some(t3_agent),
        Some(json!({ "state": "running" })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "transcript_uri": "file:///tmp/run-transcript.jsonl" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.sweep_runs(), 0);
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{t3_agent}' AND state = 'running'"
        )),
        1,
        "sweep_runs must not clobber an interactively resumed t3 agent back to idle even after post-terminal metadata patches"
    );

    // A newer orphaned managed run on the same agent must NOT fall back to the older succeeded
    // run when sweeping: orphaned runs stay running for `end_unseen`.
    let orphan_task = t
        .task(WORKER, "t3-leases", "Newer orphaned managed t3 run")
        .await;
    let (s, orun) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": orphan_task,
            "kind": "worker",
            "origin": "managed",
            "device": "runner-a",
            "runner": "t3",
            "agent_id": t3_agent,
            "state": "running",
            "lease_ttl_secs": 30
        })),
    )
    .await;
    assert_eq!(s, 200, "{orun}");
    t.advance(TimeDelta::seconds(31));
    assert!(t.sweep_runs() >= 1);
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{t3_agent}' AND state = 'running'"
        )),
        1,
        "a newer orphaned managed run must leave the agent running for end_unseen instead of matching an older succeeded run"
    );

    // Cancelling an unstarted `queued` managed t3 run (`started_at IS NULL`) must NOT flip
    // a genuinely running agent to `idle`.
    let unstarted_agent = "t3:worker-queued-cancel";
    t.register(unstarted_agent, Some(REPO), None).await;
    let task2 = t.task(WORKER, "t3-leases", "Unstarted queued t3 run").await;
    let (s, qrun) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": task2,
            "kind": "worker",
            "origin": "managed",
            "device": "runner-a",
            "runner": "t3",
            "agent_id": unstarted_agent,
            "state": "queued"
        })),
    )
    .await;
    assert_eq!(s, 200, "{qrun}");
    let qrun_id = qrun["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{qrun_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.sweep_runs(), 0);
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{unstarted_agent}' AND state = 'running'"
        )),
        1,
        "cancelling an unstarted queued run must not transition a running agent to idle"
    );
}

#[tokio::test]
async fn deploy_train_debounces_while_sibling_in_review_batches_merges_and_flushes_p1_immediately()
{
    let t = T::new();
    let tok = create_device(&t, "runner-a").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    let dispatch_agent = "dispatch:runner-a";
    let (s, _) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/agents",
        Some(dispatch_agent),
        Some(
            json!({ "id": dispatch_agent, "runtime": "claude", "role": "coordinator", "device": "runner-a", "repo": REPO }),
        ),
    )
    .await;
    assert_eq!(s, 200);
    autopilot_board(&t, "train-board", &[REPO], 2).await;

    // Helper: put a task into `awaiting_after_merge` with a standard deploy/upgrade.sh pass.
    let make_deploy_waiting = |title: &str, prio: &str| {
        let t = &t;
        let tok = &tok;
        let title = title.to_owned();
        let prio = prio.to_owned();
        async move {
            let tid = t
                .task_with(
                    WORKER,
                    json!({ "board": "train-board", "title": title, "priority": prio }),
                )
                .await;
            assert_eq!(t.claim(WORKER, &tid).await.0, 200);
            assert_eq!(
                t.patch(WORKER, &tid, json!({ "status": "review" })).await.0,
                200
            );
            let (s, rev) = send_as(
                t,
                tok,
                "POST",
                "/v1/runs",
                None,
                Some(json!({
                    "task_id": tid,
                    "kind": "review",
                    "origin": "managed",
                    "device": "runner-a",
                    "runner": "acp",
                    "agent_id": REVIEWER,
                    "state": "running",
                    "lease_ttl_secs": 300
                })),
            )
            .await;
            assert_eq!(s, 200, "{rev}");
            let rev_id = rev["id"].as_str().unwrap();
            let pass_note = t
                .ok(
                    "POST",
                    &format!("/v1/tasks/{tid}/notes"),
                    Some(REVIEWER),
                    Some(json!({
                        "agent": REVIEWER,
                        "kind": "decision",
                        "text": "review: pass. Ready.\nafter merge: deploy/upgrade.sh --yes (server + devices)\npr: https://github.com/example/repo/pull/10"
                    })),
                )
                .await;
            let pass_id = pass_note["id"].as_i64().unwrap();
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rev_id}"),
                    None,
                    Some(json!({ "state": "succeeded" })),
                )
                .await
                .0,
                200
            );
            let (s, _) = send_as(
                t,
                tok,
                "POST",
                &format!("/v1/tasks/{tid}/notes"),
                Some(dispatch_agent),
                Some(json!({
                    "agent": dispatch_agent,
                    "kind": "note",
                    "text": format!("note: merged; waiting for after-merge checks (pass #{pass_id}):\npr: https://github.com/example/repo/pull/10\ncommit: 1111111111111111111111111111111111111111")
                })),
            )
            .await;
            assert_eq!(s, 200);
            tid
        }
    };

    let d1 = make_deploy_waiting("Merged deploy task 1", "p2").await;
    // A sibling task is STILL in pre-merge review -> Deploy Train debounces d1 for 5m!
    let sibling = t
        .task(WORKER, "train-board", "Sibling still in review")
        .await;
    assert_eq!(t.claim(WORKER, &sibling).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &sibling, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    let claim_merge = || {
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["deterministic"],
            "capabilities": ["git:cloneable", "deploy:upgrade-conf"],
            "repos": [REPO],
            "supported_kinds": ["merge"],
            "max_claims": 2
        })
    };
    let (s, debounced) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{debounced}");
    assert!(
        debounced["claimed"].as_array().unwrap().is_empty(),
        "p2 deploy task must debounce while sibling PR is still in pre-merge review: {debounced}"
    );

    // Second PR merges into the train, and sibling finishes (closed) -> wave completes ->
    // Deploy Train immediately flushes BOTH d1 and d2 in ONE batched `after-merge-deploy` run!
    let d2 = make_deploy_waiting("Merged deploy task 2", "p2").await;
    t.exec(&format!(
        "UPDATE tasks SET status = 'done' WHERE id = '{sibling}'"
    ));
    let (s, train) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{train}");
    let claimed = train["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "both merged tasks must coalesce into ONE deploy run: {train}"
    );
    let tasks: Vec<&str> = claimed[0]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(
        tasks.len(),
        2,
        "deploy train must carry both tasks: {train}"
    );
    assert!(
        tasks.contains(&d1.as_str()) && tasks.contains(&d2.as_str()),
        "{tasks:?}"
    );
    assert!(
        claimed[0]["run"]["title"]
            .as_str()
            .unwrap()
            .starts_with("after-merge-deploy "),
        "{train}"
    );
    // Cancel that train run so locks release, then verify P1 flushes IMMEDIATELY even with sibling in review!
    let train_run_id = claimed[0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{train_run_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    t.exec(&format!(
        "UPDATE tasks SET status = 'done' WHERE id IN ('{d1}', '{d2}')"
    ));

    let sibling2 = t
        .task(WORKER, "train-board", "Another sibling in review")
        .await;
    assert_eq!(t.claim(WORKER, &sibling2).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &sibling2, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    let p1_deploy = make_deploy_waiting("Urgent P1 hotfix", "p1").await;
    let (s, urgent) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{urgent}");
    assert_eq!(
        urgent["claimed"].as_array().unwrap().len(),
        1,
        "P1 deploy must bypass debounce and flush immediately: {urgent}"
    );
    assert_eq!(urgent["claimed"][0]["task_id"], p1_deploy);
}

#[tokio::test]
async fn server_default_goal_review_every_secs_throttles_unset_project_boards() {
    let t = T::with(|c| c.defaults.default_goal_review_every_secs = Some(21_600));
    let tok = create_device(&t, "runner-a").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "goal-def", &[REPO], 1).await;
    t.as_user(
        "PATCH",
        "/v1/boards/goal-def",
        Some(json!({ "goal": "Ship reliable code" })),
    )
    .await;

    let t1 = t.task(WORKER, "goal-def", "First completed task").await;
    assert_eq!(t.claim(WORKER, &t1).await.0, 200);
    assert_eq!(
        t.done(
            WORKER,
            &t1,
            json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }])
        )
        .await
        .0
        .as_u16(),
        200
    );
    let claim_goal = || {
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["goal"],
            "max_claims": 1
        })
    };
    let (s, g1) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{g1}");
    assert_eq!(g1["claimed"].as_array().unwrap().len(), 1, "{g1}");
    let g1_id = g1["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{g1_id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{g1_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 30 minutes later, a 2nd task finishes: server default 6h cooldown must throttle a 2nd goal run!
    t.advance(TimeDelta::minutes(30));
    let t2 = t.task(WORKER, "goal-def", "Second completed task").await;
    assert_eq!(t.claim(WORKER, &t2).await.0, 200);
    assert_eq!(
        t.done(
            WORKER,
            &t2,
            json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }])
        )
        .await
        .0
        .as_u16(),
        200
    );
    let (s, g2) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{g2}");
    assert!(
        g2["claimed"].as_array().unwrap().is_empty(),
        "default_goal_review_every_secs must throttle back-to-back goal review within 6h: {g2}"
    );

    // After 6h total, goal review is allowed again!
    t.advance(TimeDelta::hours(6));
    let (s, g3) = claim_as(&t, &tok, claim_goal()).await;
    assert_eq!(s, 200, "{g3}");
    assert_eq!(
        g3["claimed"].as_array().unwrap().len(),
        1,
        "goal review must resume once default_goal_review_every_secs elapses: {g3}"
    );

    // Server default `Some(0)` disables goal reviews on unset project boards.
    let t_off = T::with(|c| c.defaults.default_goal_review_every_secs = Some(0));
    let tok_off = create_device(&t_off, "runner-off").await;
    t_off.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t_off, "goal-off", &[REPO], 1).await;
    t_off
        .as_user(
            "PATCH",
            "/v1/boards/goal-off",
            Some(json!({ "goal": "No auto goal" })),
        )
        .await;
    let toff = t_off.task(WORKER, "goal-off", "Done task").await;
    assert_eq!(t_off.claim(WORKER, &toff).await.0, 200);
    assert_eq!(
        t_off
            .done(
                WORKER,
                &toff,
                json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }])
            )
            .await
            .0
            .as_u16(),
        200
    );
    let (s, goff) = claim_as(
        &t_off,
        &tok_off,
        json!({
            "device": "runner-off",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["goal"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{goff}");
    assert!(
        goff["claimed"].as_array().unwrap().is_empty(),
        "default_goal_review_every_secs=0 must disable goal reviews on unset project boards: {goff}"
    );
}

#[tokio::test]
async fn deterministic_after_merge_deploy_routes_only_to_device_with_upgrade_conf_capability() {
    let t = T::new();
    // Higher-preference runner (like Mac Pro) without `deploy:upgrade-conf`, and lower-preference
    // runner (like Mac Air) with `deploy:upgrade-conf` custody.
    let pro_tok = create_device(&t, "mac-pro").await;
    let air_tok = create_device(&t, "mac-air").await;
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/admin/devices/mac-pro",
            Some(json!({ "preference": 10 })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/admin/devices/mac-air",
            Some(json!({ "preference": 5 })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "agent-board", &[REPO], 2).await;

    let task_id = make_reviewed_task(
        &t,
        "agent-board",
        "Deploy-custody routed change",
        Some(
            "review: pass. Clean diff.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/781",
        ),
    )
    .await;
    // Also attach a worker-only capability (`tool:xcode`) to verify that the deploy custodian
    // (`mac-air`, advertising `deploy:upgrade-conf` without `tool:xcode`) is NOT stalled by
    // worker-only task.requires on the deterministic deploy train.
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "requires": ["tool:xcode"] }))
            .await
            .0,
        200
    );

    let dispatch_pro = "dispatch:mac-pro";
    assert_eq!(
        send_as(
            &t,
            &pro_tok,
            "POST",
            "/v1/agents",
            Some(dispatch_pro),
            Some(json!({
                "id": dispatch_pro,
                "device": "mac-pro",
                "runtime": "claude",
                "role": "coordinator",
            })),
        )
        .await
        .0,
        200
    );

    // 1. Pre-merge merge run CAN still run on mac-pro (no upgrade.conf needed to merge a PR).
    let pro_claim = json!({
        "device": "mac-pro",
        "free_units": 8,
        "runners": ["t3", "acp", "deterministic"],
        "capabilities": ["os:macos", "arch:arm64", "git:cloneable"],
        "repos": [REPO],
        "supported_kinds": ["review", "merge"],
    });
    let (s, r1) = claim_as(&t, &pro_tok, pro_claim.clone()).await;
    assert_eq!(s, 200, "{r1}");
    assert_eq!(r1["claimed"].as_array().unwrap().len(), 1, "{r1}");
    assert_eq!(r1["claimed"][0]["run"]["kind"], "merge", "{r1}");
    let m1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &pro_tok,
            "PATCH",
            &format!("/v1/runs/{m1}"),
            None,
            Some(json!({ "state": "running", "agent_id": dispatch_pro })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &pro_tok,
            "POST",
            &format!("/v1/tasks/{task_id}/notes"),
            Some(dispatch_pro),
            Some(json!({
                "agent": dispatch_pro,
                "kind": "note",
                "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/781\ncommit: 0123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes",
            })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &pro_tok,
            "PATCH",
            &format!("/v1/runs/{m1}"),
            None,
            Some(json!({
                "state": "succeeded",
                "outcome": { "status": "awaiting_after_merge" },
            })),
        )
        .await
        .0,
        200
    );

    // 2. Now mac-pro (without `deploy:upgrade-conf`) MUST NOT claim `after-merge-deploy`
    //    and MUST receive a `requires` hold naming `deploy:upgrade-conf` instead of claiming,
    //    failing, or falling back to an LLM review judge.
    let (s, pro_after) = claim_as(&t, &pro_tok, pro_claim).await;
    assert_eq!(s, 200, "{pro_after}");
    assert!(
        pro_after["claimed"].as_array().unwrap().is_empty(),
        "host without deploy:upgrade-conf must not claim after-merge-deploy: {pro_after}"
    );
    let holds = pro_after["holds_summary"].as_array().unwrap();
    assert!(
        holds.iter().any(|h| {
            h["reason"] == "requires"
                && h["detail"]
                    .as_str()
                    .is_some_and(|d| d.contains("deploy:upgrade-conf"))
        }),
        "expected requires hold for deploy:upgrade-conf: {pro_after}"
    );

    // 3. mac-air (advertising `deploy:upgrade-conf`) claims the zero-LLM `after-merge-deploy`.
    let (s, air_after) = claim_as(
        &t,
        &air_tok,
        json!({
            "device": "mac-air",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["os:macos", "arch:arm64", "git:cloneable", "deploy:upgrade-conf"],
            "repos": [REPO],
            "supported_kinds": ["review", "merge"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{air_after}");
    assert_eq!(
        air_after["claimed"].as_array().unwrap().len(),
        1,
        "{air_after}"
    );
    assert_eq!(
        air_after["claimed"][0]["run"]["kind"], "merge",
        "{air_after}"
    );
    assert_eq!(
        air_after["claimed"][0]["run"]["runner"], "deterministic",
        "{air_after}"
    );
    assert!(
        air_after["claimed"][0]["run"]["title"]
            .as_str()
            .unwrap()
            .starts_with("after-merge-deploy "),
        "{air_after}"
    );
}

#[tokio::test]
async fn managed_llm_runs_including_worker_and_judges_prefer_acp_and_fall_back_to_t3() {
    let t = T::new();
    let dual_tok = create_device(&t, "mac-dual").await;
    let t3_only_tok = create_device(&t, "mac-t3-only").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;

    // 1. Triage on feedback board (`board-feedback`): prefers `acp` on ["t3", "acp", "deterministic"],
    //    falls back to `t3` on ["t3", "deterministic"].
    let _fb1 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Triage ACP preference 1\ndetails" })),
        )
        .await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true, "repos": [REPO] })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.advance(TimeDelta::seconds(120));
    let (s, tri_acp) = claim_as(
        &t,
        &dual_tok,
        json!({
            "device": "mac-dual",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["triage"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{tri_acp}");
    assert_eq!(tri_acp["claimed"][0]["run"]["kind"], "triage", "{tri_acp}");
    assert_eq!(
        tri_acp["claimed"][0]["run"]["runner"], "acp",
        "triage must prefer acp even when device lists t3 first: {tri_acp}"
    );
    let tri_run_id = tri_acp["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "PATCH",
            &format!("/v1/runs/{tri_run_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    let (s, tri_t3) = claim_as(
        &t,
        &t3_only_tok,
        json!({
            "device": "mac-t3-only",
            "free_units": 4,
            "runners": ["t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["triage"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{tri_t3}");
    assert_eq!(tri_t3["claimed"][0]["run"]["kind"], "triage", "{tri_t3}");
    assert_eq!(
        tri_t3["claimed"][0]["run"]["runner"], "t3",
        "triage must fall back to t3 when device lacks acp: {tri_t3}"
    );
    let tri_run2 = tri_t3["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &t3_only_tok,
            "PATCH",
            &format!("/v1/runs/{tri_run2}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // 2. Verdict on a project board: prefers `acp`, falls back to `t3`.
    autopilot_board(&t, "judge-pref", &[REPO], 2).await;
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/boards/judge-pref",
            Some(json!({ "goal": "Ship reliable scheduler" })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    let prop_id = t
        .task_with(
            WORKER,
            json!({
                "board": "judge-pref",
                "title": "Proposal: Fast-lane verdict test",
                "body": "Proposal: test verdict ACP preference",
                "priority": "p1",
                "auto": false,
            }),
        )
        .await;
    let (s, verd_acp) = claim_as(
        &t,
        &dual_tok,
        json!({
            "device": "mac-dual",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["verdict"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{verd_acp}");
    assert_eq!(
        verd_acp["claimed"][0]["run"]["kind"], "verdict",
        "{verd_acp}"
    );
    assert_eq!(verd_acp["claimed"][0]["run"]["runner"], "acp", "{verd_acp}");
    let verd_run1 = verd_acp["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "PATCH",
            &format!("/v1/runs/{verd_run1}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    let (s, verd_t3) = claim_as(
        &t,
        &t3_only_tok,
        json!({
            "device": "mac-t3-only",
            "free_units": 4,
            "runners": ["t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["verdict"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{verd_t3}");
    assert_eq!(verd_t3["claimed"][0]["run"]["kind"], "verdict", "{verd_t3}");
    assert_eq!(verd_t3["claimed"][0]["run"]["runner"], "t3", "{verd_t3}");
    let verd_run2 = verd_t3["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &t3_only_tok,
            "PATCH",
            &format!("/v1/runs/{verd_run2}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // 3. Curate on the same project board (has pending proposal): prefers `acp`, falls back to `t3`.
    let (s, cur_acp) = claim_as(
        &t,
        &dual_tok,
        json!({
            "device": "mac-dual",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["curate"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{cur_acp}");
    assert_eq!(cur_acp["claimed"][0]["run"]["kind"], "curate", "{cur_acp}");
    assert_eq!(cur_acp["claimed"][0]["run"]["runner"], "acp", "{cur_acp}");
    let cur_run1 = cur_acp["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "PATCH",
            &format!("/v1/runs/{cur_run1}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    let (s, cur_t3) = claim_as(
        &t,
        &t3_only_tok,
        json!({
            "device": "mac-t3-only",
            "free_units": 4,
            "runners": ["t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["curate"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{cur_t3}");
    assert_eq!(cur_t3["claimed"][0]["run"]["kind"], "curate", "{cur_t3}");
    assert_eq!(cur_t3["claimed"][0]["run"]["runner"], "t3", "{cur_t3}");
    let cur_run2 = cur_t3["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &t3_only_tok,
            "PATCH",
            &format!("/v1/runs/{cur_run2}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // 4. Goal on a rested project board with a done task: prefers `acp`, falls back to `t3`.
    assert_eq!(
        t.patch(
            WORKER,
            &prop_id,
            json!({ "status": "dropped", "reason": "done testing verdict" }),
        )
        .await
        .0,
        200
    );
    let done_id = t.task(WORKER, "judge-pref", "Completed task").await;
    assert_eq!(t.claim(WORKER, &done_id).await.0, 200);
    assert_eq!(
        t.done(
            WORKER,
            &done_id,
            json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }]),
        )
        .await
        .0
        .as_u16(),
        200
    );
    let (s, goal_acp) = claim_as(
        &t,
        &dual_tok,
        json!({
            "device": "mac-dual",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["goal"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{goal_acp}");
    assert_eq!(goal_acp["claimed"][0]["run"]["kind"], "goal", "{goal_acp}");
    assert_eq!(goal_acp["claimed"][0]["run"]["runner"], "acp", "{goal_acp}");
    let goal_run1 = goal_acp["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "PATCH",
            &format!("/v1/runs/{goal_run1}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    let (s, goal_t3) = claim_as(
        &t,
        &t3_only_tok,
        json!({
            "device": "mac-t3-only",
            "free_units": 4,
            "runners": ["t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["goal"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{goal_t3}");
    assert_eq!(goal_t3["claimed"][0]["run"]["kind"], "goal", "{goal_t3}");
    assert_eq!(goal_t3["claimed"][0]["run"]["runner"], "t3", "{goal_t3}");

    // 5. Pre-merge Review, after-merge Review, and managed autopilot Worker all prefer `acp`
    //    (falling back to `t3` when absent and honoring explicit task `preferred_runner`).
    let work_id = t.task(WORKER, "judge-pref", "Normal worker task").await;
    let rev_id = t.task(WORKER, "judge-pref", "Normal review task").await;
    assert_eq!(t.claim(WORKER, &rev_id).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &rev_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{rev_id}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/787",
        })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "idle" })),
    )
    .await;

    let (s, rev_acp) = claim_as(
        &t,
        &dual_tok,
        json!({
            "device": "mac-dual",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["review"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{rev_acp}");
    assert_eq!(rev_acp["claimed"][0]["task_id"], rev_id, "{rev_acp}");
    assert_eq!(
        rev_acp["claimed"][0]["run"]["runner"], "acp",
        "pre-merge review must prefer acp even when device lists t3 first: {rev_acp}"
    );
    let rev_run1 = rev_acp["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "PATCH",
            &format!("/v1/runs/{rev_run1}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // Fallback to `t3` when device does not advertise `acp`.
    let (s, rev_t3) = claim_as(
        &t,
        &t3_only_tok,
        json!({
            "device": "mac-t3-only",
            "free_units": 4,
            "runners": ["t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["review"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{rev_t3}");
    assert_eq!(rev_t3["claimed"][0]["task_id"], rev_id, "{rev_t3}");
    assert_eq!(
        rev_t3["claimed"][0]["run"]["runner"], "t3",
        "pre-merge review must fall back cleanly to t3 when acp is absent: {rev_t3}"
    );
    let rev_run2 = rev_t3["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &t3_only_tok,
            "PATCH",
            &format!("/v1/runs/{rev_run2}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // Explicit task `preferred_runner: "t3"` still overrides default `acp` for review.
    assert_eq!(
        t.patch(WORKER, &rev_id, json!({ "preferred_runner": "t3" }))
            .await
            .0,
        200
    );
    let (s, rev_explicit) = claim_as(
        &t,
        &dual_tok,
        json!({
            "device": "mac-dual",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["review"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{rev_explicit}");
    assert_eq!(
        rev_explicit["claimed"][0]["run"]["runner"], "t3",
        "explicit task preferred_runner must still win for review: {rev_explicit}"
    );
    let rev_run3 = rev_explicit["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "PATCH",
            &format!("/v1/runs/{rev_run3}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );

    // After-merge Review candidate (non-standard after-merge check -> LLM review) also prefers `acp`
    // and falls back to `t3` when `acp` is absent.
    t.register(REVIEWER, Some(REPO), None).await;
    assert_eq!(
        t.patch(WORKER, &rev_id, json!({ "preferred_runner": null }))
            .await
            .0,
        200
    );
    let pass_note = t
        .ok(
            "POST",
            &format!("/v1/tasks/{rev_id}/notes"),
            Some(REVIEWER),
            Some(json!({
                "agent": REVIEWER,
                "kind": "decision",
                "text": "review: pass. Good.\npr: https://github.com/example/repo/pull/787\nafter merge: verify live metrics",
            })),
        )
        .await;
    let pass_id = pass_note["id"].as_i64().unwrap();
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "PATCH",
            &format!("/v1/runs/{rev_run3}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let dispatch_dual = "dispatch:mac-dual";
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "POST",
            "/v1/agents",
            Some(dispatch_dual),
            Some(json!({
                "id": dispatch_dual,
                "device": "mac-dual",
                "runtime": "antigravity",
                "role": "coordinator",
                "repo": REPO,
            })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "POST",
            &format!("/v1/tasks/{rev_id}/notes"),
            Some(dispatch_dual),
            Some(json!({
                "agent": dispatch_dual,
                "kind": "note",
                "text": format!(
                    "note: merged; waiting for after-merge checks (pass #{pass_id}):\npr: https://github.com/example/repo/pull/787\ncommit: 0123456789abcdef0123456789abcdef01234567\nbase: main\nleft: verify live metrics"
                ),
            })),
        )
        .await
        .0,
        200
    );

    let (s, after_acp) = claim_as(
        &t,
        &dual_tok,
        json!({
            "device": "mac-dual",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["review"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{after_acp}");
    assert_eq!(after_acp["claimed"][0]["task_id"], rev_id, "{after_acp}");
    assert!(
        after_acp["claimed"][0]["run"]["title"]
            .as_str()
            .unwrap()
            .starts_with("after-merge "),
        "expected after-merge review candidate: {after_acp}"
    );
    assert_eq!(
        after_acp["claimed"][0]["run"]["runner"], "acp",
        "after-merge review must prefer acp even when device lists t3 first: {after_acp}"
    );
    let after_run1 = after_acp["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "PATCH",
            &format!("/v1/runs/{after_run1}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    let (s, after_t3) = claim_as(
        &t,
        &t3_only_tok,
        json!({
            "device": "mac-t3-only",
            "free_units": 4,
            "runners": ["t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["review"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{after_t3}");
    assert_eq!(
        after_t3["claimed"][0]["run"]["runner"], "t3",
        "after-merge review must fall back cleanly to t3 when acp is absent: {after_t3}"
    );

    let (s, work_acp) = claim_as(
        &t,
        &dual_tok,
        json!({
            "device": "mac-dual",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{work_acp}");
    assert_eq!(work_acp["claimed"][0]["task_id"], work_id, "{work_acp}");
    assert_eq!(
        work_acp["claimed"][0]["run"]["runner"], "acp",
        "autopilot worker must prefer acp even when device lists t3 first: {work_acp}"
    );
    let work_run1 = work_acp["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &dual_tok,
            "PATCH",
            &format!("/v1/runs/{work_run1}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // Worker falls back cleanly to `t3` when device does not advertise `acp`.
    let (s, work_t3) = claim_as(
        &t,
        &t3_only_tok,
        json!({
            "device": "mac-t3-only",
            "free_units": 4,
            "runners": ["t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{work_t3}");
    assert_eq!(work_t3["claimed"][0]["task_id"], work_id, "{work_t3}");
    assert_eq!(
        work_t3["claimed"][0]["run"]["runner"], "t3",
        "autopilot worker must fall back cleanly to t3 when acp is absent: {work_t3}"
    );
    let work_run2 = work_t3["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &t3_only_tok,
            "PATCH",
            &format!("/v1/runs/{work_run2}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // Explicit task `preferred_runner: "t3"` still overrides default `acp` for worker.
    assert_eq!(
        t.patch(WORKER, &work_id, json!({ "preferred_runner": "t3" }))
            .await
            .0,
        200
    );
    let (s, work_explicit) = claim_as(
        &t,
        &dual_tok,
        json!({
            "device": "mac-dual",
            "free_units": 4,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{work_explicit}");
    assert_eq!(
        work_explicit["claimed"][0]["task_id"], work_id,
        "{work_explicit}"
    );
    assert_eq!(
        work_explicit["claimed"][0]["run"]["runner"], "t3",
        "explicit task preferred_runner='t3' must still win for worker: {work_explicit}"
    );
}

#[tokio::test]
async fn dispatch_claim_exempts_review_from_soft_pace_and_lifts_fresh_reading_at_next_day() {
    let t = T::new();
    let tok = create_device(&t, "mac-pace-rev").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "pace-rev", &[REPO], 2).await;

    // Lower usage_stop_at to 90 so soft pace (line ~15.8%) is well below both usage_stop_at
    // and hard reserve (95.0%).
    t.ok(
        "PATCH",
        "/v1/boards/pace-rev",
        None,
        Some(json!({ "usage_stop_at": 90 })),
    )
    .await;
    let (s, v) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": 5.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let _worker_task = t.task(WORKER, "pace-rev", "Ready worker task").await;
    let rev_task = make_reviewed_task(&t, "pace-rev", "Ready for review", None).await;
    let _proposal = t
        .task_with(
            WORKER,
            json!({
                "board": "pace-rev",
                "title": "Proposal needing verdict",
                "body": "Proposal: test verdict hold during soft pace",
                "auto": false,
            }),
        )
        .await;

    // 5 days + 10m until weekly reset => next_day is t0 + 10m; 6 days left => line = 95/6 = 15.83%.
    let t0 = t.state.now();
    let week_reset = t0 + TimeDelta::days(5) + TimeDelta::minutes(10);
    let report = |read_at: chrono::DateTime<chrono::Utc>,
                  seven_day_pct: f64,
                  five_hour_pct: f64| {
        json!({
            "five_hour": { "percent": five_hour_pct, "resets_at": (read_at + TimeDelta::hours(4)).to_rfc3339() },
            "seven_day": { "percent": seven_day_pct, "resets_at": week_reset.to_rfc3339() },
            "read_at": read_at.to_rfc3339(),
        })
    };
    let (s, _) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(t0, 0.0, 2.0)),
    )
    .await;
    assert_eq!(s, 200);
    t.advance(TimeDelta::minutes(8)); // t0 + 8m (2m before next_day)
    let (s, _) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(t.state.now(), 25.0, 2.0)),
    )
    .await;
    assert_eq!(s, 200);

    // 1. Soft daily pace hold (25% >= 15.83%, below usage_stop_at=90 and hard=95):
    //    worker and verdict are held by quota, while review IS claimed!
    let claim_body = |kinds: &[&str]| {
        json!({
            "device": "mac-pace-rev",
            "free_units": 8,
            "runners": ["acp", "t3"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": kinds,
            "quota_bucket": { "provider": "antigravity", "account": "default" },
        })
    };
    let (s, resp) = claim_as(&t, &tok, claim_body(&["worker", "verdict"])).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "worker and verdict must stay held under soft pace limit (0): {resp}"
    );
    assert_eq!(resp["holds_summary"][0]["reason"], "quota", "{resp}");

    let (s, resp) = claim_as(&t, &tok, claim_body(&["review"])).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "review", "{resp}");
    assert_eq!(resp["claimed"][0]["task_id"], rev_task, "{resp}");

    // 2. Fresh reading crossing next_day (t0 + 11m, reading only 3m old):
    //    soft daily pace hold lifts immediately and worker IS claimed!
    t.advance(TimeDelta::minutes(3)); // t0 + 11m
    let (s, resp) = claim_as(&t, &tok, claim_body(&["worker"])).await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "worker", "{resp}");

    // 3. Hard limits STILL hold review judges: first usage_stop_at (5h = 92% >= 90%),
    //    then weekly hard reserve (7d = 96% >= 95% with usage_stop_at = 99%).
    let rev_task_2 = make_reviewed_task(&t, "pace-rev", "Review held by hard limits", None).await;
    let (s, _) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(t.state.now(), 30.0, 92.0)),
    )
    .await;
    assert_eq!(s, 200);
    let (s, resp) = claim_as(&t, &tok, claim_body(&["review"])).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "usage_stop_at must still hold review judges ({rev_task_2}): {resp}"
    );
    assert_eq!(resp["holds_summary"][0]["reason"], "quota", "{resp}");

    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/pace-rev",
            Some(json!({ "usage_stop_at": 99 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.advance(TimeDelta::minutes(1));
    let (s, _) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(t.state.now(), 96.0, 10.0)),
    )
    .await;
    assert_eq!(s, 200);
    let (s, resp) = claim_as(&t, &tok, claim_body(&["review"])).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "weekly hard reserve line must still hold review judges: {resp}"
    );
    assert_eq!(resp["holds_summary"][0]["reason"], "quota", "{resp}");
}

#[tokio::test]
async fn llm_fast_spawn_failure_exponential_backoff_clears_and_allows_peer_device() {
    let t = T::new();
    let tok_a = create_device(&t, "mac-a").await;
    let tok_b = create_device(&t, "mac-b").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "backoff", &[REPO], 2).await;

    // A parked review task ready for pre-merge review (PR note present, owner ended).
    let rev_task = make_reviewed_task(&t, "backoff", "Flaky review spawn", None).await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{rev_task}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/42"
        })),
    )
    .await;

    // Also add an unrelated ready auto worker task so we can verify zero head-of-line blocking
    // and runner-success backoff clearing.
    let work_task = t.task(WORKER, "backoff", "Healthy worker task").await;

    let claim_review = |device: &str, runner: &str| {
        json!({
            "device": device,
            "free_units": 8,
            "runners": [runner],
            "repos": [REPO],
            "supported_kinds": ["review"],
        })
    };

    // 1. First fast spawn failure on (mac-a, acp) -> 30s backoff + Trail Rule scheduler_holds row.
    let (s, r1) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{r1}");
    assert_eq!(r1["claimed"][0]["task_id"], rev_task);
    let run1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "failed", "reason": "Unknown option thought_level" })),
        )
        .await
        .0,
        200
    );

    // Held immediately at +0s and +29s on (mac-a, acp).
    let (s, hold0) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{hold0}");
    assert!(hold0["claimed"].as_array().unwrap().is_empty(), "{hold0}");
    assert_eq!(hold0["holds_summary"][0]["reason"], "spawn_backoff");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduler_holds WHERE reason = 'spawn_backoff'"),
        1,
        "spawn_backoff must write one hourly-deduplicated Trail Rule scheduler_holds row"
    );

    // Alternate eligible device mac-b is NOT blocked by mac-a's device-local failure!
    let (s, peer_claim) = claim_as(&t, &tok_b, claim_review("mac-b", "acp")).await;
    assert_eq!(s, 200, "{peer_claim}");
    assert_eq!(peer_claim["claimed"][0]["task_id"], rev_task);
    let peer_run = peer_claim["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    // Cancel peer_run so rev_task stays in review for testing mac-a's backoff schedule.
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PATCH",
            &format!("/v1/runs/{peer_run}"),
            None,
            Some(json!({ "state": "cancelled", "reason": "test release" })),
        )
        .await
        .0,
        200
    );

    // Alternate runner ("t3") on mac-a is not blocked by ("acp") failure either; verify mac-a
    // on "acp" stays held at +29s and unlocks at +30s.
    t.advance(TimeDelta::seconds(29));
    let (s, hold29) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{hold29}");
    assert!(hold29["claimed"].as_array().unwrap().is_empty(), "{hold29}");
    assert_eq!(hold29["holds_summary"][0]["reason"], "spawn_backoff");
    // Hourly deduplication keeps scheduler_holds at 1 row.
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduler_holds WHERE reason = 'spawn_backoff'"),
        1
    );

    // 2. At +30s backoff expires -> 2nd fast failure (running 10s <= 30s) engages 60s backoff.
    t.advance(TimeDelta::seconds(1));
    let (s, r2) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{r2}");
    let run2 = r2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(10));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "failed", "reason": "fast crash 10s" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(59));
    let (s, h59) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{h59}");
    assert!(h59["claimed"].as_array().unwrap().is_empty(), "{h59}");
    t.advance(TimeDelta::seconds(1));

    // 3. 3rd consecutive fast failure -> 120s backoff.
    let (s, r3) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{r3}");
    let run3 = r3["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run3}"),
            None,
            Some(json!({ "state": "failed", "reason": "fast fail 3" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(119));
    let (s, h119) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{h119}");
    assert!(h119["claimed"].as_array().unwrap().is_empty(), "{h119}");
    t.advance(TimeDelta::seconds(1));

    // 4. 4th consecutive fast failure -> 300s backoff cap.
    let (s, r4) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{r4}");
    let run4 = r4["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run4}"),
            None,
            Some(json!({ "state": "failed", "reason": "fast fail 4" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(299));
    let (s, h299) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{h299}");
    assert!(h299["claimed"].as_array().unwrap().is_empty(), "{h299}");
    t.advance(TimeDelta::seconds(1));

    // 5. 5th consecutive fast failure stays capped at 300s, then a task note clears it immediately
    //    (even without advancing the clock!) and resets the streak back to 1 (30s).
    let (s, r5) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{r5}");
    let run5 = r5["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run5}"),
            None,
            Some(json!({ "state": "failed", "reason": "fast fail 5" })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{rev_task}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "note", "text": "pushed fixed commit" })),
    )
    .await;
    let (s, r6) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{r6}");
    assert_eq!(
        r6["claimed"][0]["task_id"], rev_task,
        "task note must clear spawn_backoff immediately: {r6}"
    );
    let run6 = r6["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run6}"),
            None,
            Some(json!({ "state": "failed", "reason": "fresh fail after note" })),
        )
        .await
        .0,
        200
    );
    // Streak reset to 1 (30s): held at +29s, open at +30s — NOT 300s!
    t.advance(TimeDelta::seconds(29));
    let (s, h_reset) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{h_reset}");
    assert!(
        h_reset["claimed"].as_array().unwrap().is_empty(),
        "{h_reset}"
    );
    t.advance(TimeDelta::seconds(1));
    let (s, r7) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{r7}");
    let run7 = r7["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run7}"),
            None,
            Some(json!({ "state": "failed", "reason": "fail before runner success" })),
        )
        .await
        .0,
        200
    );

    // 6. Another managed run succeeding on (mac-a, acp) clears backoff immediately!
    let (s, w_claim) = claim_as(
        &t,
        &tok_a,
        json!({
            "device": "mac-a",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{w_claim}");
    assert_eq!(w_claim["claimed"][0]["task_id"], work_task);
    let w_run = w_claim["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{w_run}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{w_run}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, r8) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{r8}");
    assert_eq!(
        r8["claimed"][0]["task_id"], rev_task,
        "another succeeded run on (device, runner) must clear spawn_backoff: {r8}"
    );
    let run8 = r8["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 7. A slow failure (> 30s running) does NOT trigger fast spawn-failure backoff.
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run8}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(31));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run8}"),
            None,
            Some(json!({ "state": "failed", "reason": "timed out after 31s" })),
        )
        .await
        .0,
        200
    );
    let (s, r9) = claim_as(&t, &tok_a, claim_review("mac-a", "acp")).await;
    assert_eq!(s, 200, "{r9}");
    assert_eq!(
        r9["claimed"][0]["task_id"], rev_task,
        "slow failure (>30s) must not engage fast spawn_backoff: {r9}"
    );
}

#[tokio::test]
async fn waiting_external_merge_run_coalesces_polls_releases_locks_and_recovers_cleanly() {
    let t = T::new();
    let tok_a = create_device(&t, "mac-a").await;
    let tok_b = create_device(&t, "mac-b").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "mw", &[REPO], 2).await;

    let task1 = make_reviewed_task(
        &t,
        "mw",
        "PR waiting on CI",
        Some("review: pass. LGTM.\npr: https://github.com/example/repo/pull/101"),
    )
    .await;
    let task2 = make_reviewed_task(
        &t,
        "mw",
        "Sibling PR ready now",
        Some("review: pass. LGTM.\npr: https://github.com/example/repo/pull/102"),
    )
    .await;

    let claim_merge = |dev: &str| {
        json!({
            "device": dev,
            "free_units": 4,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["merge"]
        })
    };

    // 1. Poll #1 on mac-a claims task1, sees pending CI, and parks in `waiting_external`.
    let (s, c1) = claim_as(&t, &tok_a, claim_merge("mac-a")).await;
    assert_eq!(s, 200, "{c1}");
    assert_eq!(c1["claimed"][0]["task_id"], task1);
    let run1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    // Refusing conflict_keys while entering waiting_external on a merge run.
    let (bad_s, bad_v) = send_as(
        &t,
        &tok_a,
        "PATCH",
        &format!("/v1/runs/{run1}"),
        None,
        Some(json!({
            "state": "waiting_external",
            "conflict_keys": [{ "key": format!("repo:{REPO}:merge"), "max": 1 }]
        })),
    )
    .await;
    assert_eq!(bad_s, 400, "{bad_v}");

    let (s, w1) = send_as(
        &t,
        &tok_a,
        "PATCH",
        &format!("/v1/runs/{run1}"),
        None,
        Some(json!({
            "state": "waiting_external",
            "outcome": {
                "status": "deferred",
                "reason": "checks still pending",
                "pr_head_sha": "aaa111",
                "poll_count": 1
            },
            "reason": "checks still pending"
        })),
    )
    .await;
    assert_eq!(s, 200, "{w1}");
    assert_eq!(w1["state"], "waiting_external");
    assert!(
        w1["conflict_locks"].as_array().is_none_or(Vec::is_empty),
        "waiting_external merge must release repo:<repo>:merge lock immediately: {w1}"
    );
    assert!(
        w1["lease_expires_at"].is_string(),
        "waiting_external merge must carry a bounded wait lease: {w1}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM run_outcomes WHERE run_id = '{run1}'"
        )),
        0
    );

    // 2. Sibling task2 on the SAME repo immediately claims repo:<repo>:merge and completes!
    let (s, c_sib) = claim_as(&t, &tok_a, claim_merge("mac-a")).await;
    assert_eq!(s, 200, "{c_sib}");
    assert_eq!(
        c_sib["claimed"][0]["task_id"], task2,
        "sibling PR on same repo must not be blocked by waiting_external merge: {c_sib}"
    );
    let sib_run = c_sib["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{sib_run}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{sib_run}"),
            None,
            Some(json!({ "state": "succeeded", "outcome": { "status": "merged_and_done" } })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.done(WORKER, &task2, check(0)).await.0.as_u16(), 200);

    // 3. Backoff 60s -> 180s -> 300s reuses the EXACT SAME run1 row even across devices!
    t.advance(TimeDelta::seconds(59));
    assert!(
        claim_as(&t, &tok_b, claim_merge("mac-b")).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "poll_count=1 must stay in 60s cooldown at 59s"
    );
    t.advance(TimeDelta::seconds(1));
    let (s, c2) = claim_as(&t, &tok_b, claim_merge("mac-b")).await;
    assert_eq!(s, 200, "{c2}");
    assert_eq!(c2["claimed"][0]["task_id"], task1);
    assert_eq!(
        c2["claimed"][0]["run"]["id"], run1,
        "re-poll must reuse the exact same waiting_external merge run row"
    );
    assert_eq!(c2["claimed"][0]["run"]["device"], "mac-b");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM runs WHERE task_id = '{task1}' AND kind = 'merge'"
        )),
        1
    );

    // mac-b transitions running -> waiting_external with poll_count=2 (180s backoff).
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "checks still pending",
                    "pr_head_sha": "aaa111",
                    "poll_count": 2
                }
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(179));
    assert!(
        claim_as(&t, &tok_b, claim_merge("mac-b")).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "poll_count=2 must stay in 180s cooldown at 179s"
    );
    t.advance(TimeDelta::seconds(1));
    let (s, c3) = claim_as(&t, &tok_b, claim_merge("mac-b")).await;
    assert_eq!(s, 200, "{c3}");
    assert_eq!(c3["claimed"][0]["run"]["id"], run1);

    // mac-b updates to poll_count=3 (300s backoff).
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "checks still pending",
                    "pr_head_sha": "aaa111",
                    "poll_count": 3
                }
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(299));
    assert!(
        claim_as(&t, &tok_b, claim_merge("mac-b")).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "poll_count=3 must stay in 300s cooldown at 299s"
    );
    // A new note on task1 wakes the parked merge run immediately!
    t.ok(
        "POST",
        &format!("/v1/tasks/{task1}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "note", "text": "pushed new CI commit" })),
    )
    .await;
    let (s, c4) = claim_as(&t, &tok_a, claim_merge("mac-a")).await;
    assert_eq!(s, 200, "{c4}");
    assert_eq!(c4["claimed"][0]["run"]["id"], run1);
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM runs WHERE task_id = '{task1}' AND kind = 'merge'"
        )),
        1
    );

    // 4. Stale device heartbeat past sticky_grace (10m) does NOT orphan waiting_external merge,
    //    but exceeding its 30m wait lease DOES orphan it with Trail Rule evidence and recovers!
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "checks still pending",
                    "pr_head_sha": "aaa111",
                    "poll_count": 3
                }
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(11));
    t.sweep_runs();
    let mid_run = t.ok("GET", &format!("/v1/runs/{run1}"), None, None).await;
    assert_eq!(
        mid_run["state"], "waiting_external",
        "fleet-reclaimable waiting_external merge must not orphan at 11m sticky grace: {mid_run}"
    );

    // Advance past the 30-minute wait lease without polling -> sweeper orphans run1 cleanly!
    t.advance(TimeDelta::minutes(20));
    t.sweep_runs();
    let orphaned = t.ok("GET", &format!("/v1/runs/{run1}"), None, None).await;
    assert_eq!(orphaned["state"], "orphaned", "{orphaned}");
    let evs = t.ok("GET", "/v1/events?limit=50", None, None).await;
    assert!(
        evs["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["type"] == "run_orphaned"
                && e["payload"]["run_id"] == run1
                && e["payload"]["cause"] == "lease_expired"),
        "expected Trail Rule run_orphaned event for expired waiting merge: {evs}"
    );

    // Next dispatch/claim recovers by creating a fresh run2!
    let (s, c5) = claim_as(&t, &tok_b, claim_merge("mac-b")).await;
    assert_eq!(s, 200, "{c5}");
    let run2 = c5["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_ne!(run2, run1);
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "checks still pending", "poll_count": 1 }
            })),
        )
        .await
        .0,
        200
    );

    // 5. POST /v1/runs/{run2}/cancel cancels a waiting_external merge immediately (no wake_id).
    let (cs, cv) = send_as(
        &t,
        &tok_b,
        "POST",
        &format!("/v1/runs/{run2}/cancel"),
        None,
        Some(json!({ "reason": "operator cancelled CI wait" })),
    )
    .await;
    assert_eq!(cs, 200, "{cv}");
    assert_eq!(cv["state"], "cancelled");
    assert!(
        cv.get("wake_id").is_none() || cv["wake_id"].is_null(),
        "cancelling waiting_external merge must not enqueue sticky wake: {cv}"
    );

    // 6. Task leaving review (`done --take`) is NOT blocked by a waiting_external merge run
    //    and immediately cancels it with Trail Rule `run_cancelled`.
    let (s, c6) = claim_as(&t, &tok_a, claim_merge("mac-a")).await;
    assert_eq!(s, 200, "{c6}");
    let run3 = c6["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run3}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run3}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "checks still pending", "poll_count": 1 }
            })),
        )
        .await
        .0,
        200
    );
    let t1_ver = t.ok("GET", &format!("/v1/tasks/{task1}"), None, None).await["task"]["version"]
        .as_i64()
        .unwrap();
    let dv = t
        .ok(
            "POST",
            &format!("/v1/tasks/{task1}/done"),
            Some(REVIEWER),
            Some(json!({
                "agent": REVIEWER,
                "version": t1_ver,
                "take": true,
                "evidence": check(0)
            })),
        )
        .await;
    assert_eq!(
        dv["status"], "done",
        "done --take must succeed while merge is waiting_external: {dv}"
    );
    let run3_after = t.ok("GET", &format!("/v1/runs/{run3}"), None, None).await;
    assert_eq!(
        run3_after["state"], "cancelled",
        "completing task must immediately cancel parked waiting_external merge: {run3_after}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM run_outcomes WHERE run_id = '{run3}'"
        )),
        0,
        "cancelled deferred waiting merge must not bloat run_outcomes"
    );
}

#[tokio::test]
async fn waiting_external_merge_obsolete_sweep_rank_filter_and_deploy_train_coalescing() {
    let t = T::new();
    let tok = create_device(&t, "mac-obs").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    let disp_agent = "dispatch:mac-obs";
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(disp_agent),
            Some(json!({
                "id": disp_agent,
                "runtime": "claude",
                "device": "mac-obs",
                "role": "coordinator",
                "repo": REPO
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "obs", &[REPO], 2).await;

    let claim_merge = |caps: Vec<&str>| {
        json!({
            "device": "mac-obs",
            "free_units": 4,
            "runners": ["deterministic"],
            "capabilities": caps,
            "repos": [REPO],
            "supported_kinds": ["merge"]
        })
    };

    // 1. Pure `["rank"]` shifts and empty-field server notices must NOT clear merge cooldown.
    let t_rank = make_reviewed_task(
        &t,
        "obs",
        "Rank shift test",
        Some("review: pass. LGTM.\npr: https://github.com/example/repo/pull/201"),
    )
    .await;
    let (s, c1) = claim_as(&t, &tok, claim_merge(vec![])).await;
    assert_eq!(s, 200, "{c1}");
    let r1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "checks still pending", "poll_count": 1 }
            })),
        )
        .await
        .0,
        200
    );
    // Re-rank t_rank and emit an empty-field server notice: neither may break cooldown at +10s!
    t.ok(
        "POST",
        "/v1/boards/obs/rank",
        Some(WORKER),
        Some(json!({ "agent": WORKER, "tasks": [t_rank] })),
    )
    .await;
    t.advance(TimeDelta::seconds(10));
    assert!(
        claim_as(&t, &tok, claim_merge(vec![])).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "pure rank shift must not clear waiting_external merge cooldown"
    );

    // 2. Obsolete sweep runs BEFORE lease expiry: voiding the pass and advancing 45m (>30m wait
    //    lease) must cancel r1 with `cause: "merge_wait_obsolete"`, NOT orphan it!
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{t_rank}/notes"),
            Some(disp_agent),
            Some(json!({
                "agent": disp_agent,
                "kind": "decision",
                "text": "review: void. Needs rework."
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(45));
    t.sweep_runs();
    let r1_after = t.ok("GET", &format!("/v1/runs/{r1}"), None, None).await;
    assert_eq!(
        r1_after["state"], "cancelled",
        "obsolete waiting merge must be cancelled before lease expiry can orphan it: {r1_after}"
    );
    let evs = t.ok("GET", "/v1/events?limit=30", None, None).await;
    assert!(
        evs["events"].as_array().unwrap().iter().any(|e| {
            e["type"] == "run_cancelled"
                && e["payload"]["run_id"] == r1
                && e["payload"]["cause"] == "merge_wait_obsolete"
        }),
        "expected merge_wait_obsolete Trail Rule event: {evs}"
    );

    // 3. Turning off board autopilot keeps a parked waiting_external merge run alive on sweep
    //    so active off-autopilot boards still finish reviewing and merging tasks in `review`.
    let t_ap = make_reviewed_task(
        &t,
        "obs",
        "Autopilot off test",
        Some("review: pass. LGTM.\npr: https://github.com/example/repo/pull/202"),
    )
    .await;
    let (s, c_ap) = claim_as(&t, &tok, claim_merge(vec![])).await;
    assert_eq!(s, 200, "{c_ap}");
    let r_ap = c_ap["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r_ap}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r_ap}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "checks still pending", "poll_count": 1 }
            })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "PATCH",
        "/v1/boards/obs",
        None,
        Some(json!({ "autopilot": false })),
    )
    .await;
    t.sweep_runs();
    let r_ap_after = t.ok("GET", &format!("/v1/runs/{r_ap}"), None, None).await;
    assert_eq!(
        r_ap_after["state"], "waiting_external",
        "disabling autopilot on an active board must keep parked waiting_external merge run alive: {r_ap_after}"
    );
    assert_eq!(t.done(WORKER, &t_ap, check(0)).await.0.as_u16(), 200);
    t.sweep_runs();
    let r_ap_done = t.ok("GET", &format!("/v1/runs/{r_ap}"), None, None).await;
    assert_eq!(
        r_ap_done["state"], "cancelled",
        "closing the task must cancel its parked waiting_external merge run: {r_ap_done}"
    );
    assert_eq!(t.done(WORKER, &t_rank, check(0)).await.0.as_u16(), 200);

    // 4. Batched after-merge-deploy train reuses a parked waiting_external run AND cancels any
    //    duplicate parked waiting merge run on another train member!
    t.ok(
        "PATCH",
        "/v1/boards/obs",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    let dep1 = make_reviewed_task(
        &t,
        "obs",
        "Deploy train 1",
        Some("review: pass. LGTM.\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/203"),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{dep1}/notes"),
            Some(disp_agent),
            Some(json!({
                "agent": disp_agent,
                "kind": "note",
                "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/203\ncommit: 1111111111111111111111111111111111111111\nbase: main\nleft: deploy/upgrade.sh --yes"
            })),
        )
        .await
        .0,
        200
    );
    let (s, cd1) = claim_as(
        &t,
        &tok,
        claim_merge(vec!["git:cloneable", "deploy:upgrade-conf"]),
    )
    .await;
    assert_eq!(s, 200, "{cd1}");
    assert!(
        !cd1["claimed"].as_array().unwrap().is_empty(),
        "expected after-merge-deploy claim: {cd1}"
    );
    assert!(
        cd1["claimed"][0]["run"]["title"]
            .as_str()
            .unwrap()
            .starts_with("after-merge-deploy "),
        "expected after-merge-deploy run: {cd1}"
    );
    let rd1 = cd1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rd1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rd1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "waiting for main CI `image` job on 1111111111111111111111111111111111111111",
                    "pr_head_sha": "1111111111111111111111111111111111111111",
                    "poll_count": 1
                }
            })),
        )
        .await
        .0,
        200
    );

    // Add a second deploy-train task dep2 and seed a second waiting_external merge run on dep2.
    let dep2 = make_reviewed_task(
        &t,
        "obs",
        "Deploy train 2",
        Some("review: pass. LGTM.\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/204"),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{dep2}/notes"),
            Some(disp_agent),
            Some(json!({
                "agent": disp_agent,
                "kind": "note",
                "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/204\ncommit: 2222222222222222222222222222222222222222\nbase: main\nleft: deploy/upgrade.sh --yes"
            })),
        )
        .await
        .0,
        200
    );
    let (s, rd2_body) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": dep2,
            "kind": "merge",
            "device": "mac-obs",
            "runner": "deterministic",
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{rd2_body}");
    let rd2 = rd2_body["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rd2}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "waiting for main CI `image` job", "poll_count": 1 }
            })),
        )
        .await
        .0,
        200
    );

    // Once cooldown expires (+60s), batched deploy train re-claims rd1 covering BOTH dep1 & dep2
    // and automatically cancels the superseded waiting merge run rd2!
    t.advance(TimeDelta::seconds(60));
    let (s, cd_train) = claim_as(
        &t,
        &tok,
        claim_merge(vec!["git:cloneable", "deploy:upgrade-conf"]),
    )
    .await;
    assert_eq!(s, 200, "{cd_train}");
    assert_eq!(cd_train["claimed"][0]["run"]["id"], rd1);
    let train_tasks = cd_train["claimed"][0]["tasks"].as_array().unwrap();
    assert_eq!(train_tasks.len(), 2, "{cd_train}");
    let rd2_after = t.ok("GET", &format!("/v1/runs/{rd2}"), None, None).await;
    assert_eq!(
        rd2_after["state"], "cancelled",
        "superseded waiting deploy run must be cancelled when coalesced into train: {rd2_after}"
    );
}

#[tokio::test]
async fn soft_concurrency_throttle_caps_workers_at_80_percent_records_hold_and_releases() {
    let t = T::new();
    let tok = create_device(&t, "mac-throttle").await;
    let (hs, hv) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-throttle/heartbeat",
        None,
        Some(json!({
            "os": "macos",
            "arch": "aarch64",
            "capacity": { "cpu_cores": 8, "mem_gb": 16, "weight_units": 8 },
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "repos": [REPO]
        })),
    )
    .await;
    assert_eq!(hs, 200, "{hv}");
    // Two active autopilot boards sharing the same antigravity/default quota bucket,
    // each with parallel_tasks = 2.
    for slug in ["alpha", "beta"] {
        t.board(slug, &[REPO]).await;
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/boards/{slug}"),
                Some(json!({ "autopilot": true, "parallel_tasks": 2, "usage_stop_at": 99 })),
            )
            .await;
        assert!(s.is_success(), "{v}");
    }
    t.register("t3:seed", Some(REPO), None).await;
    let a1 = t.task("t3:seed", "alpha", "Alpha work 1").await;
    let a2 = t.task("t3:seed", "alpha", "Alpha work 2").await;
    let b1 = t.task("t3:seed", "beta", "Beta work 1").await;

    // Configure antigravity/default weekly reserve = 5.0% with reset 5 days ahead:
    // anchor = 20.0%, line = 20 + (95 - 20) / 5 = 35.0% (daily share = 15.0%).
    // 80% of daily share = 20.0 + 0.80 * 15.0 = 32.0% (well before line - 2 = 33.0%).
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default/reserve",
        Some("t3:seed"),
        Some(json!({ "reserve": 5.0 })),
    )
    .await;
    let reset_at =
        (super::start() + TimeDelta::days(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let report = |pct: f64, now_offset_min: i64| {
        let read_at = (super::start() + TimeDelta::minutes(now_offset_min))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        json!({
            "seven_day": { "percent": pct, "resets_at": reset_at },
            "read_at": read_at,
        })
    };
    let claim_req = |max_claims: u32| {
        json!({
            "device": "mac-throttle",
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["worker", "review", "merge"],
            "quota_bucket": { "provider": "antigravity", "account": "default" },
            "max_claims": max_claims,
        })
    };

    // Initial anchor at 20.0% (0% of daily share).
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(20.0, 0)),
    )
    .await;

    // Jump to 32.2% (>= 32.0% = 80% of daily share, still below line 35.0%).
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(32.2, 5)),
    )
    .await;

    // An off-autopilot board with an interactive doing task must NOT starve throttled autopilot
    // boards down to 0 workers.
    t.board("manual", &[REPO]).await;
    let m1 = t.task("t3:seed", "manual", "Manual interactive work").await;
    assert_eq!(t.claim("t3:seed", &m1).await.0, 200);

    // Request max_claims=3: soft concurrency throttle MUST admit 1 autopilot worker across all
    // boards sharing the bucket AND record Trail Rule `quota` holds for the throttled round-1
    // workers even on this very first burst!
    let (s, r1) = claim_as(&t, &tok, claim_req(3)).await;
    assert_eq!(s, 200, "{r1}");
    let claimed1 = r1["claimed"].as_array().unwrap();
    assert_eq!(
        claimed1.len(),
        1,
        "soft throttle at >=80% daily share must cap concurrent autopilot workers to 1: {r1}"
    );
    let burst_holds = r1["holds_summary"].as_array().unwrap();
    assert!(
        burst_holds.iter().any(|h| h["reason"] == "quota"),
        "multi-claim burst from 0 workers must surface round-1 soft throttle quota hold: {r1}"
    );
    let burst_persisted = t.count(
        "SELECT COUNT(*) FROM scheduler_holds \
         WHERE reason = 'quota' AND detail LIKE '%daily pace soft throttle%'",
    );
    assert!(
        burst_persisted >= 1,
        "multi-claim burst from 0 workers must persist Trail Rule hold in scheduler_holds"
    );
    let first_run_id = claimed1[0]["run"]["id"].as_str().unwrap().to_owned();

    // A follow-up claim while that 1 worker is active must admit 0 workers (neither on alpha
    // nor on beta) and record a Trail Rule `scheduler_holds` row with reason='quota'.
    let (s, r2) = claim_as(&t, &tok, claim_req(2)).await;
    assert_eq!(s, 200, "{r2}");
    assert_eq!(
        r2["claimed"].as_array().unwrap().len(),
        0,
        "second worker across boards must be held while throttled: {r2}"
    );
    let holds = r2["holds_summary"].as_array().unwrap();
    let quota_hold = holds
        .iter()
        .find(|h| h["reason"] == "quota")
        .unwrap_or_else(|| panic!("expected quota hold summary: {r2}"));
    let detail = quota_hold["detail"].as_str().unwrap();
    assert!(
        detail.contains("daily pace soft throttle") && detail.contains("throttle_at=32.0%"),
        "Trail Rule detail must name soft throttle rule and numbers: {detail}"
    );
    let persisted_holds = t.count(
        "SELECT COUNT(*) FROM scheduler_holds \
         WHERE reason = 'quota' AND detail LIKE '%daily pace soft throttle%'",
    );
    assert!(
        persisted_holds >= 1,
        "Trail Rule must persist soft throttle hold in scheduler_holds"
    );

    // Advance past the next pace day (24h later): fresh reading is now past next_day, so the
    // previous day's soft throttle releases and a 2nd worker can be claimed immediately!
    let _ = (a1, a2, b1);
    t.advance(TimeDelta::hours(24));
    // Re-heartbeat so device is online, and keep first_run_id live (renew its lease first? No,
    // advance by 24h expires lease unless we check below-80% release first; test both!).
    // Mark first_run_id succeeded and report a fresh new-day reading at 32.5% (new anchor=32.5%,
    // 0% of day 2's share): soft throttle is off and max_claims=2 claims BOTH remaining workers!
    let _ = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{first_run_id}"),
        None,
        Some(json!({ "state": "cancelled" })),
    )
    .await;
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(32.5, 24 * 60 + 5)),
    )
    .await;
    let (s, r3) = claim_as(&t, &tok, claim_req(2)).await;
    assert_eq!(s, 200, "{r3}");
    assert_eq!(
        r3["claimed"].as_array().unwrap().len(),
        2,
        "soft throttle must release on the next pace day and admit full concurrency: {r3}"
    );
}

#[tokio::test]
async fn expedited_worker_admitted_on_idle_board_during_soft_throttle_and_capped_at_one() {
    let t = T::new();
    let tok = create_device(&t, "mac-exp-throttle").await;
    let repos = [
        "github.com/acme/alpha",
        "github.com/acme/beta",
        "github.com/acme/gamma",
        "github.com/acme/delta",
    ];
    let (hs, hv) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-exp-throttle/heartbeat",
        None,
        Some(json!({
            "os": "macos",
            "arch": "aarch64",
            "capacity": { "cpu_cores": 8, "mem_gb": 16, "weight_units": 8 },
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "repos": repos,
        })),
    )
    .await;
    assert_eq!(hs, 200, "{hv}");

    // Active autopilot boards sharing `antigravity/default`, each with `parallel_tasks = 2`.
    for (slug, repo) in [("alpha", repos[0]), ("beta", repos[1]), ("gamma", repos[2])] {
        t.board(slug, &[repo]).await;
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/boards/{slug}"),
                Some(json!({ "autopilot": true, "parallel_tasks": 2, "usage_stop_at": 99 })),
            )
            .await;
        assert!(s.is_success(), "{v}");
    }
    t.register("t3:seed", Some(repos[0]), None).await;

    // Seed one normal worker on `alpha` that will occupy the fleet's 1 soft-throttled slot.
    let a1 = t.task("t3:seed", "alpha", "Alpha in-flight worker").await;

    // Configure antigravity/default weekly reserve = 5.0%, reset 5 days ahead:
    // anchor = 20.0%, line = 35.0%, soft_throttle_line = 32.0% (80% of daily share).
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default/reserve",
        Some("t3:seed"),
        Some(json!({ "reserve": 5.0 })),
    )
    .await;
    let reset_at =
        (super::start() + TimeDelta::days(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let report = |pct: f64, now_offset_min: i64| {
        let read_at = (super::start() + TimeDelta::minutes(now_offset_min))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        json!({
            "seven_day": { "percent": pct, "resets_at": reset_at },
            "read_at": read_at,
        })
    };
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(20.0, 0)),
    )
    .await;
    t.advance(TimeDelta::minutes(5));
    // 32.2% is in [32.0%, 35.0%): soft-throttled, below daily line and hard reserve line.
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(32.2, 5)),
    )
    .await;

    let claim_req = |max_claims: u32| {
        json!({
            "device": "mac-exp-throttle",
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "repos": repos,
            "supported_kinds": ["worker"],
            "quota_bucket": { "provider": "antigravity", "account": "default" },
            "max_claims": max_claims,
        })
    };

    // 1. Claim `a1` on `alpha`, establishing 1 autopilot worker in flight across the fleet.
    let (s, r_alpha) = claim_as(&t, &tok, claim_req(1)).await;
    assert_eq!(s, 200, "{r_alpha}");
    let claimed_alpha = r_alpha["claimed"].as_array().unwrap();
    assert_eq!(claimed_alpha.len(), 1, "{r_alpha}");
    assert_eq!(claimed_alpha[0]["task_id"], a1);

    // 2. Seed two expedited tasks on idle autopilot board `beta` (`parallel_tasks = 2`) and
    //    one normal P1 task on idle autopilot board `gamma`.
    let b_exp_1 = t
        .task_with(
            "t3:seed",
            json!({
                "board": "beta",
                "title": "Beta expedited 1",
                "priority": "p2",
                "auto": true
            }),
        )
        .await;
    let b_exp_2 = t
        .task_with(
            "t3:seed",
            json!({
                "board": "beta",
                "title": "Beta expedited 2",
                "priority": "p3",
                "auto": true
            }),
        )
        .await;
    for id in [&b_exp_1, &b_exp_2] {
        let ver = t.get_task(id).await["version"].as_i64().unwrap();
        assert_eq!(
            t.as_user(
                "PATCH",
                &format!("/v1/tasks/{id}"),
                Some(json!({ "version": ver, "expedited": true })),
            )
            .await
            .0
            .as_u16(),
            200
        );
    }
    let _g_norm = t
        .task_with(
            "t3:seed",
            json!({
                "board": "gamma",
                "title": "Gamma normal P1",
                "priority": "p1",
                "auto": true
            }),
        )
        .await;

    // 3. During soft-throttled usage with `alpha` holding 1 in-flight worker, requesting
    //    `max_claims = 3` MUST admit `b_exp_1` on idle board `beta`, keep `b_exp_2` capped
    //    at `board.parallel_tasks.min(1) == 1`, and keep `gamma`'s normal worker held by the
    //    fleet-wide soft throttle.
    let (s, r_beta) = claim_as(&t, &tok, claim_req(3)).await;
    assert_eq!(s, 200, "{r_beta}");
    let claimed_beta = r_beta["claimed"].as_array().unwrap();
    assert_eq!(
        claimed_beta.len(),
        1,
        "must admit exactly 1 expedited worker on idle board beta during soft throttle: {r_beta}"
    );
    assert_eq!(claimed_beta[0]["task_id"], b_exp_1);

    // 4. Follow-up claim while `alpha` and `beta` each have 1 worker in flight:
    //    - `b_exp_2` on `beta` is held by `parallel_tasks` (1/1), NOT admitted as a 2nd worker.
    //    - `_g_norm` on `gamma` is held by `quota` (`daily pace soft throttle`).
    let (s, r_follow) = claim_as(&t, &tok, claim_req(2)).await;
    assert_eq!(s, 200, "{r_follow}");
    assert_eq!(
        r_follow["claimed"].as_array().unwrap().len(),
        0,
        "2nd expedited worker on beta and normal worker on gamma must both wait: {r_follow}"
    );
    let holds = r_follow["holds_summary"].as_array().unwrap();
    let parallel_hold = holds
        .iter()
        .find(|h| h["reason"] == "parallel_tasks")
        .unwrap_or_else(|| panic!("expected parallel_tasks hold for b_exp_2: {r_follow}"));
    assert!(
        parallel_hold["detail"]
            .as_str()
            .is_some_and(|d| d.contains("beta") && d.contains("1/1")),
        "2nd expedited worker on beta must be capped at 1/1: {r_follow}"
    );
    let quota_hold = holds
        .iter()
        .find(|h| h["reason"] == "quota")
        .unwrap_or_else(|| panic!("expected soft-throttle quota hold for gamma: {r_follow}"));
    assert!(
        quota_hold["detail"]
            .as_str()
            .is_some_and(|d| d.contains("gamma") && d.contains("daily pace soft throttle")),
        "normal worker on gamma must still be held by daily pace soft throttle: {r_follow}"
    );

    // 5. Hard gate (`usage_stop_at`) still holds an expedited worker on an idle autopilot board
    //    during soft-throttled usage (`32.2% >= 30%`).
    t.board("delta", &[repos[3]]).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/delta",
            Some(json!({ "autopilot": true, "parallel_tasks": 2, "usage_stop_at": 30 })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let d_exp = t
        .task_with(
            "t3:seed",
            json!({
                "board": "delta",
                "title": "Delta expedited over usage_stop_at",
                "priority": "p1",
                "auto": true
            }),
        )
        .await;
    let d_ver = t.get_task(&d_exp).await["version"].as_i64().unwrap();
    assert_eq!(
        t.as_user(
            "PATCH",
            &format!("/v1/tasks/{d_exp}"),
            Some(json!({ "version": d_ver, "expedited": true })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    let (s, r_delta) = claim_as(&t, &tok, claim_req(2)).await;
    assert_eq!(s, 200, "{r_delta}");
    assert_eq!(
        r_delta["claimed"].as_array().unwrap().len(),
        0,
        "usage_stop_at hard gate must still hold expedited worker on delta: {r_delta}"
    );
    let delta_quota_persisted = t.count(
        "SELECT COUNT(*) FROM scheduler_holds \
         WHERE board = 'delta' AND reason = 'quota' AND detail LIKE '%over usage_stop_at%'",
    );
    assert!(
        delta_quota_persisted >= 1,
        "usage_stop_at hold for expedited delta worker must be persisted: {r_delta}"
    );
}

#[tokio::test]
async fn expedited_bypasses_soft_daily_pace_runs_singleton_triage_fast_lanes_verdict_and_outranks_p1()
 {
    let t = T::with(|cfg| {
        cfg.defaults.judge_batch_debounce_secs = 300;
        cfg.defaults.judge_batch_min_size = 3;
    });
    let tok = create_device(&t, "mac-exp").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(DISPATCH_MAC, Some(REPO), None).await;

    // Configure active autopilot project board `alpha` (parallel_tasks=2, daily Curate enabled)
    // and active autopilot `board-feedback`.
    autopilot_board(&t, "alpha", &[REPO], 2).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/alpha",
            Some(json!({ "verdict_judges": true, "curate_every_secs": 86_400 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // Seed two feedback items (creating `board-feedback`), then enable autopilot on it.
    let fb_norm = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Normal minor feedback item" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let fb_exp = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Urgent broken hook feedback item" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true, "repos": [REPO] })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // Expedite `fb_exp` as user.
    let fb_exp_ver = t.get_task(&fb_exp).await["version"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{fb_exp}"),
            Some(json!({ "version": fb_exp_ver, "expedited": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // Put antigravity/default into SOFT daily pace hold (`pace_limit == 0`, `!hard_held`,
    // below `usage_stop_at = 90`):
    // reserve = 10% -> hard_line = 90%; 5 days left, anchor = 20% -> line = 20 + (90 - 20)/5 = 34%.
    // Report 35% (>= line 34%, < hard_line 90%).
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default/reserve",
        Some(WORKER),
        Some(json!({ "reserve": 10.0 })),
    )
    .await;
    let reset_at =
        (super::start() + TimeDelta::days(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let report = |pct: f64, offset_min: i64| {
        let read_at = (super::start() + TimeDelta::minutes(offset_min))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        json!({
            "seven_day": { "percent": pct, "resets_at": reset_at },
            "read_at": read_at,
        })
    };
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(20.0, 0)),
    )
    .await;
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(35.0, 5)),
    )
    .await;

    let claim_kinds = |kinds: &[&str], max_claims: u32| {
        json!({
            "device": "mac-exp",
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": kinds,
            "quota_bucket": { "provider": "antigravity", "account": "default" },
            "max_claims": max_claims,
        })
    };

    // 1. Triage during soft daily pace hold + active debounce:
    //    `fb_exp` runs immediately as a SINGLETON (`tasks == [fb_exp]`), never bundled with
    //    `fb_norm`, and `fb_norm` stays held.
    let (s, triage_resp) = claim_as(&t, &tok, claim_kinds(&["triage"], 3)).await;
    assert_eq!(s, 200, "{triage_resp}");
    let claimed = triage_resp["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "only expedited triage should run: {triage_resp}"
    );
    assert_eq!(claimed[0]["run"]["kind"], "triage");
    assert_eq!(claimed[0]["tasks"], json!([fb_exp]));
    assert_ne!(fb_norm, fb_exp);

    // Cancel triage run and clear `fb_exp` so later steps are clean.
    let triage_run_id = claimed[0]["run"]["id"].as_str().unwrap().to_owned();
    let _ = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{triage_run_id}"),
        None,
        Some(json!({ "state": "cancelled" })),
    )
    .await;

    // 2. Verdict during soft daily pace hold + daily Curate enabled + active debounce:
    //    Two p2 agent proposals on `alpha`: only the expedited one fast-lanes past daily Curate
    //    to immediate `Verdict` without debounce and without bundling the unexpedited proposal.
    let prop_norm = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Routine agent proposal",
                "body": "Proposal: low-priority cleanup",
                "priority": "p2",
                "auto": false
            }),
        )
        .await;
    let prop_exp = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Urgent agent proposal",
                "body": "Proposal: critical fix from expedited triage",
                "priority": "p2",
                "auto": false
            }),
        )
        .await;
    let prop_exp_ver = t.get_task(&prop_exp).await["version"].as_i64().unwrap();
    assert_eq!(
        t.as_user(
            "PATCH",
            &format!("/v1/tasks/{prop_exp}"),
            Some(json!({ "version": prop_exp_ver, "expedited": true })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    let (s, verdict_resp) = claim_as(&t, &tok, claim_kinds(&["verdict", "curate"], 3)).await;
    assert_eq!(s, 200, "{verdict_resp}");
    let claimed = verdict_resp["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "only expedited proposal verdict should bypass Curate & soft pace: {verdict_resp}"
    );
    assert_eq!(claimed[0]["run"]["kind"], "verdict");
    assert_eq!(claimed[0]["tasks"], json!([prop_exp]));
    assert!(
        !claimed[0]["tasks"]
            .as_array()
            .unwrap()
            .contains(&json!(prop_norm))
    );

    // 3. Workers during soft daily pace hold (`parallel_tasks = 2`):
    //    2 expedited ready tasks + 1 normal P1 ready task -> admits EXACTLY 1 expedited worker
    //    (`board.parallel_tasks.min(1)`), while the 2nd expedited worker and normal P1 wait.
    let w_norm_p1 = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Normal P1 task",
                "priority": "p1",
                "rank": 1,
                "auto": true
            }),
        )
        .await;
    let w_exp_1 = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Expedited P2 task 1",
                "priority": "p2",
                "auto": true
            }),
        )
        .await;
    let w_exp_2 = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Expedited P3 task 2",
                "priority": "p3",
                "auto": true
            }),
        )
        .await;
    for id in [&w_exp_1, &w_exp_2] {
        let ver = t.get_task(id).await["version"].as_i64().unwrap();
        assert_eq!(
            t.as_user(
                "PATCH",
                &format!("/v1/tasks/{id}"),
                Some(json!({ "version": ver, "expedited": true })),
            )
            .await
            .0
            .as_u16(),
            200
        );
    }
    let (s, worker_resp) = claim_as(&t, &tok, claim_kinds(&["worker"], 3)).await;
    assert_eq!(s, 200, "{worker_resp}");
    let claimed = worker_resp["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "soft daily pace bypass must cap expedited workers to 1 slot: {worker_resp}"
    );
    assert_eq!(claimed[0]["task_id"], w_exp_1);
    let w1_run_id = claimed[0]["run"]["id"].as_str().unwrap().to_owned();

    // 4. Review during soft daily pace hold: expedited task in review is claimed.
    let rev_task = make_reviewed_task(&t, "alpha", "Expedited PR awaiting review", None).await;
    let rev_ver = t.get_task(&rev_task).await["version"].as_i64().unwrap();
    assert_eq!(
        t.as_user(
            "PATCH",
            &format!("/v1/tasks/{rev_task}"),
            Some(json!({ "version": rev_ver, "expedited": true })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    let (s, rev_resp) = claim_as(&t, &tok, claim_kinds(&["review"], 1)).await;
    assert_eq!(s, 200, "{rev_resp}");
    let claimed = rev_resp["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "expedited review must run during soft pace: {rev_resp}"
    );
    assert_eq!(claimed[0]["task_id"], rev_task);

    // 5. Ranking when pace is NOT holding: expedited P3 unranked outranks normal P1 rank #1.
    let _ = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{w1_run_id}"),
        None,
        Some(json!({ "state": "cancelled" })),
    )
    .await;
    // Drop `w_exp_1` so only `w_exp_2` (P3 unranked, expedited) vs `w_norm_p1` (P1 rank #1) remain.
    let w1_ver = t.get_task(&w_exp_1).await["version"].as_i64().unwrap();
    assert_eq!(
        t.as_user(
            "PATCH",
            &format!("/v1/tasks/{w_exp_1}"),
            Some(json!({ "version": w1_ver, "status": "dropped", "reason": "done with check" })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    // Advance into the next pace day with low usage so pace is NOT holding.
    t.advance(TimeDelta::hours(24));
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(35.0, 24 * 60 + 5)),
    )
    .await;
    let (s, rank_resp) = claim_as(&t, &tok, claim_kinds(&["worker"], 1)).await;
    assert_eq!(s, 200, "{rank_resp}");
    let claimed = rank_resp["claimed"].as_array().unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        claimed[0]["task_id"], w_exp_2,
        "expedited P3 unranked must outrank normal P1 rank #1 ({w_norm_p1}): {rank_resp}"
    );
}

#[tokio::test]
async fn expedited_still_respects_all_hard_gates_and_limits() {
    let t = T::new();
    let tok = create_device(&t, "mac-gates").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(DISPATCH_MAC, Some(REPO), None).await;

    autopilot_board(&t, "alpha", &[REPO], 1).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/alpha",
            Some(json!({ "usage_stop_at": 80, "verdict_judges": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let exp_task = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Expedited gated task",
                "body": "Edits crates/board-server/src/ops/dispatch.rs",
                "priority": "p1",
                "auto": true,
                "conflict_keys": [{ "key": "deploy:lock", "max": 1 }]
            }),
        )
        .await;
    let ver = t.get_task(&exp_task).await["version"].as_i64().unwrap();
    assert_eq!(
        t.as_user(
            "PATCH",
            &format!("/v1/tasks/{exp_task}"),
            Some(json!({ "version": ver, "expedited": true })),
        )
        .await
        .0
        .as_u16(),
        200
    );

    let claim_with = |free_units: u32, kinds: &[&str]| {
        json!({
            "device": "mac-gates",
            "free_units": free_units,
            "runners": ["acp", "t3", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": kinds,
            "quota_bucket": { "provider": "antigravity", "account": "default" },
            "max_claims": 2,
        })
    };

    // 1. Device capacity (`free_units = 1 < cost_units = 2`): held with Capacity.
    let (s, r) = claim_as(&t, &tok, claim_with(1, &["worker"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 0);
    assert!(
        r["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "capacity"),
        "expected capacity hold: {r}"
    );

    // 2. Conflict lock (`deploy:lock` held at max 1): held with ConflictKey.
    let blocker_run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "alpha",
                "kind": "command",
                "device": "mac",
                "runner": "deterministic",
                "state": "running",
                "conflict_keys": [{ "key": "deploy:lock", "max": 1 }]
            })),
        )
        .await;
    let blocker_run_id = blocker_run["id"].as_str().unwrap().to_owned();
    let (s, r) = claim_as(&t, &tok, claim_with(4, &["worker"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 0);
    assert!(
        r["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "conflict_key"),
        "expected conflict_key hold: {r}"
    );
    t.ok(
        "PATCH",
        &format!("/v1/runs/{blocker_run_id}"),
        Some(DISPATCH_MAC),
        Some(json!({ "state": "succeeded" })),
    )
    .await;

    // 3. Active file-lease overlap: another board's doing task holds a lease overlapping
    //    `crates/board-server/src/ops/dispatch.rs` -> held with LeaseOverlap.
    autopilot_board(&t, "other", &[REPO], 2).await;
    let lease_holder = t.task(WORKER, "other", "Editing dispatch").await;
    assert_eq!(t.claim(WORKER, &lease_holder).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "repo": REPO,
            "task": lease_holder,
            "globs": ["crates/board-server/src/ops/dispatch.rs"]
        })),
    )
    .await;
    let (s, r) = claim_as(&t, &tok, claim_with(4, &["worker"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 0);
    assert!(
        r["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "lease_overlap"),
        "expected lease_overlap hold: {r}"
    );
    assert_eq!(t.done(WORKER, &lease_holder, check(0)).await.0, 200);

    // 4. Review-backlog limit (`parallel_tasks=1` -> limit `max(3, 2) = 3`):
    //    3 tasks in `review` on `alpha` hold even expedited workers with Capacity.
    let mut review_ids = Vec::new();
    for i in 0..3 {
        let rid = t
            .task(WORKER, "alpha", &format!("Review backlog {i}"))
            .await;
        assert_eq!(t.claim(WORKER, &rid).await.0, 200);
        assert_eq!(
            t.patch(WORKER, &rid, json!({ "status": "review" })).await.0,
            200
        );
        review_ids.push(rid);
    }
    let (s, r) = claim_as(&t, &tok, claim_with(4, &["worker"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 0);
    assert!(
        r["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "capacity"),
        "expected review-backlog capacity hold: {r}"
    );
    for rid in &review_ids {
        assert_eq!(t.done(WORKER, rid, check(0)).await.0, 200);
    }

    // 5. `usage_stop_at` (80%): 5h usage at 85% holds expedited worker with Quota.
    let reset_5h =
        (super::start() + TimeDelta::hours(4)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let reset_7d =
        (super::start() + TimeDelta::days(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let read_at = super::start().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 85.0, "resets_at": reset_5h },
            "seven_day": { "percent": 20.0, "resets_at": reset_7d },
            "read_at": read_at,
        })),
    )
    .await;
    let (s, r) = claim_as(&t, &tok, claim_with(4, &["worker"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 0);
    assert!(
        r["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "quota"),
        "usage_stop_at must hold expedited worker: {r}"
    );

    // 6. Weekly hard reserve (`hard_line_reached`: reserve = 25% -> hard line = 75%, below
    //    usage_stop_at = 80%): 7d usage at 76% holds BOTH expedited worker AND expedited review!
    let rev_exp = make_reviewed_task(&t, "alpha", "Expedited review at hard reserve", None).await;
    let rev_ver = t.get_task(&rev_exp).await["version"].as_i64().unwrap();
    assert_eq!(
        t.as_user(
            "PATCH",
            &format!("/v1/tasks/{rev_exp}"),
            Some(json!({ "version": rev_ver, "expedited": true })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default/reserve",
        Some(WORKER),
        Some(json!({ "reserve": 25.0 })),
    )
    .await;
    t.advance(TimeDelta::minutes(5));
    let read_at2 =
        (super::start() + TimeDelta::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 10.0, "resets_at": reset_5h },
            "seven_day": { "percent": 76.0, "resets_at": reset_7d },
            "read_at": read_at2,
        })),
    )
    .await;
    let (s, r) = claim_as(&t, &tok, claim_with(4, &["worker", "review"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(
        r["claimed"].as_array().unwrap().len(),
        0,
        "weekly hard reserve must hold expedited worker and review: {r}"
    );
    assert!(
        r["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "quota"),
        "expected hard-reserve quota hold: {r}"
    );
    assert_eq!(t.done(WORKER, &rev_exp, check(0)).await.0, 200);

    // 7. `paused` board and `autopilot = false` board:
    //    Lower reserve so quota is clear, then verify paused and off-autopilot boards do NOT
    //    dispatch expedited tasks while preserving `expedited == true`.
    let (s, v) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": null })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // Pause `alpha` -> 0 claimed, `expedited` preserved.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/alpha",
            Some(json!({ "status": "paused" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (s, r) = claim_as(&t, &tok, claim_with(4, &["worker"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 0);
    assert_eq!(t.get_task(&exp_task).await["expedited"], true);

    // Resume `alpha` with `autopilot = false` -> 0 claimed, `expedited` preserved.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/alpha",
            Some(json!({ "status": "active", "autopilot": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (s, r) = claim_as(&t, &tok, claim_with(4, &["worker"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(r["claimed"].as_array().unwrap().len(), 0);
    assert_eq!(t.get_task(&exp_task).await["expedited"], true);

    // Also verify expedited proposal on `autopilot = false` board stays held during soft daily pace.
    let manual_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Off-autopilot expedited proposal",
                "body": "Proposal: should not bypass soft pace when autopilot is off",
                "priority": "p2",
                "auto": false
            }),
        )
        .await;
    let mp_ver = t.get_task(&manual_prop).await["version"].as_i64().unwrap();
    assert_eq!(
        t.as_user(
            "PATCH",
            &format!("/v1/tasks/{manual_prop}"),
            Some(json!({ "version": mp_ver, "expedited": true })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default/reserve",
        Some(WORKER),
        Some(json!({ "reserve": 10.0 })),
    )
    .await;
    t.advance(TimeDelta::minutes(5));
    let read_at3 = (super::start() + TimeDelta::minutes(10))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 10.0, "resets_at": reset_5h },
            "seven_day": { "percent": 76.0, "resets_at": reset_7d },
            "read_at": read_at3,
        })),
    )
    .await;
    let (s, r) = claim_as(&t, &tok, claim_with(4, &["verdict"])).await;
    assert_eq!(s, 200, "{r}");
    assert_eq!(
        r["claimed"].as_array().unwrap().len(),
        0,
        "off-autopilot board proposal must not bypass soft daily pace: {r}"
    );
    assert_eq!(t.get_task(&manual_prop).await["expedited"], true);
}

#[tokio::test]
async fn reserve_exempt_bypasses_weekly_pace_and_hard_reserve_while_keeping_usage_stop_at() {
    let t = T::new();
    let tok = create_device(&t, "mac-ex").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "exempt-d", &[REPO], 2).await;
    autopilot_board(&t, "normal-d", &[REPO], 2).await;

    // Raise usage_stop_at to 99 on both, and exempt only `exempt-d`.
    for (slug, exempt) in [("exempt-d", true), ("normal-d", false)] {
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/boards/{slug}"),
                Some(json!({ "usage_stop_at": 99, "reserve_exempt": exempt })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{v}");
    }

    let (s, v) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": 5.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let t0 = t.state.now();
    let reset_5h = (t0 + TimeDelta::hours(4)).to_rfc3339();
    let reset_7d = (t0 + TimeDelta::days(6)).to_rfc3339();
    let report = |at: board_proto::Timestamp, seven_day: f64, five_hour: f64| {
        json!({
            "five_hour": { "percent": five_hour, "resets_at": reset_5h },
            "seven_day": { "percent": seven_day, "resets_at": reset_7d },
            "read_at": at.to_rfc3339(),
        })
    };

    // Anchor at 0%, then enter 80% soft throttle zone (line = 95/6 = 15.83%, 80% = 12.67%).
    let (s, _) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(t0, 0.0, 10.0)),
    )
    .await;
    assert_eq!(s, 200);
    t.advance(TimeDelta::minutes(1));
    let (s, _) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(t.state.now(), 13.5, 10.0)),
    )
    .await;
    assert_eq!(s, 200);

    let ex1 = t.task(WORKER, "exempt-d", "Exempt task 1").await;
    let ex2 = t.task(WORKER, "exempt-d", "Exempt task 2").await;
    let norm1 = t.task(WORKER, "normal-d", "Normal task 1").await;

    let claim_body = |kinds: &[&str], limit: u32| {
        json!({
            "device": "mac-ex",
            "free_units": 6,
            "max_claims": limit,
            "runners": ["acp", "t3"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": kinds,
            "quota_bucket": { "provider": "antigravity", "account": "default" },
        })
    };

    // 1. Under 80% soft throttle, exempt-d dispatches BOTH workers up to parallel_tasks=2!
    let (s, resp) = claim_as(&t, &tok, claim_body(&["worker"], 2)).await;
    assert_eq!(s, 200, "{resp}");
    let claimed_ids: Vec<&str> = resp["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["task_id"].as_str())
        .collect();
    assert!(
        claimed_ids.contains(&ex1.as_str()) && claimed_ids.contains(&ex2.as_str()),
        "exempt-d must bypass soft concurrency throttle and dispatch both workers: {resp}"
    );
    // Cancel those two runs so we can test hard reserve cleanly.
    for c in resp["claimed"].as_array().unwrap() {
        let rid = c["run"]["id"].as_str().unwrap();
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/runs/{rid}"),
                Some(json!({ "state": "cancelled", "summary": "test reset" })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{v}");
    }

    // 2. Breach weekly hard reserve (96% >= 95%, below usage_stop_at=99):
    //    exempt-d workers and review judges dispatch; normal-d is held with Quota!
    t.advance(TimeDelta::minutes(1));
    let (s, _) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(t.state.now(), 96.0, 10.0)),
    )
    .await;
    assert_eq!(s, 200);
    let (s, resp) = claim_as(&t, &tok, claim_body(&["worker"], 4)).await;
    assert_eq!(s, 200, "{resp}");
    let claimed_ids: Vec<&str> = resp["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["task_id"].as_str())
        .collect();
    assert!(
        claimed_ids.contains(&ex1.as_str())
            && claimed_ids.contains(&ex2.as_str())
            && !claimed_ids.contains(&norm1.as_str()),
        "under hard reserve, exempt-d must dispatch while normal-d stays held: {resp}"
    );
    assert!(
        resp["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "quota"),
        "normal-d must record a quota hold: {resp}"
    );

    // 3. usage_stop_at STILL holds exempt-d when 5h >= 99%!
    let ex3 = t.task(WORKER, "exempt-d", "Exempt task 3").await;
    for c in resp["claimed"].as_array().unwrap() {
        let rid = c["run"]["id"].as_str().unwrap();
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/runs/{rid}"),
                Some(json!({ "state": "cancelled", "summary": "test reset" })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{v}");
    }
    t.advance(TimeDelta::minutes(1));
    let (s, _) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(report(t.state.now(), 96.0, 99.0)),
    )
    .await;
    assert_eq!(s, 200);
    let (s, resp) = claim_as(&t, &tok, claim_body(&["worker"], 4)).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "usage_stop_at=99 must still hold exempt-d ({ex3}): {resp}"
    );
}

#[tokio::test]
async fn git_cloneable_without_on_demand_feature_does_not_bypass_warm_repo_check() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    t.register(WORKER, Some(REPO), None).await;

    let warm_repo = "github.com/syz51/agent-board";
    let cold_verdict_repo = "github.com/acme/docs";
    let cold_worker_repo = "github.com/acme/other-repo";

    // Off-autopilot board with a pending p1 proposal -> produces a `RunKind::Verdict`
    // candidate with `needs_local_repo = true`.
    let (s, v) = t
        .as_user(
            "POST",
            "/v1/boards",
            Some(json!({
                "slug": "docs",
                "title": "Docs",
                "repos": [cold_verdict_repo],
                "autopilot": false,
                "verdict_judges": true,
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let _proposal = t
        .task_with(
            WORKER,
            json!({
                "board": "docs",
                "title": "Fix retrieval",
                "body": "Proposal: fix retrieval",
                "priority": "p1",
                "auto": false,
            }),
        )
        .await;

    // Autopilot board with a ready worker task on another cold repo.
    autopilot_board(&t, "other", &[cold_worker_repo], 1).await;
    let _cold_worker = t.task(WORKER, "other", "Cold worker task").await;

    // 1. Device advertises `git:cloneable` WITHOUT `git-clone-on-demand-v1` in
    //    `protocol_features` (matching legacy configs on Macs without on-demand cloning).
    let (s, v) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-pro/heartbeat",
        None,
        Some(json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": 8, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": 8,
            "capabilities": ["os:macos", "git:cloneable"],
            "runners": ["acp", "deterministic"],
            "repos": [warm_repo],
            "protocol_features": ["v1-json", "sse-v1", "run-events-v1", "device-rpc-v1"],
        })),
    )
    .await;
    assert_eq!(s, 200, "{v}");

    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos", "git:cloneable"],
            "repos": [warm_repo],
            "supported_kinds": ["verdict", "worker"],
            "max_claims": 2,
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "device advertising git:cloneable without git-clone-on-demand-v1 must not claim cold-repo runs: {resp}"
    );
    let holds = resp["holds_summary"].as_array().unwrap();
    assert!(
        holds.iter().any(|h| {
            h["reason"] == "repo"
                && h["detail"]
                    .as_str()
                    .unwrap_or("")
                    .contains(board_proto::GIT_CLONE_ON_DEMAND_FEATURE)
        }),
        "expected repo hold naming git-clone-on-demand-v1: {resp}"
    );

    // 2. Advertising `git-clone-on-demand-v1` WITHOUT `git:cloneable` also refuses cold repos.
    let (s, v) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-pro/heartbeat",
        None,
        Some(json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": 8, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": 8,
            "capabilities": ["os:macos"],
            "runners": ["acp", "deterministic"],
            "repos": [warm_repo],
            "protocol_features": ["v1-json", board_proto::GIT_CLONE_ON_DEMAND_FEATURE],
        })),
    )
    .await;
    assert_eq!(s, 200, "{v}");

    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos"],
            "repos": [warm_repo],
            "supported_kinds": ["verdict", "worker"],
            "max_claims": 2,
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "git-clone-on-demand-v1 without git:cloneable capability must not bypass warm-repo check: {resp}"
    );

    // 3. Warm repos still match normally without on-demand clone support.
    autopilot_board(&t, "warm", &[warm_repo], 1).await;
    let warm_task = t.task(WORKER, "warm", "Warm repo task").await;
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos"],
            "repos": [warm_repo],
            "supported_kinds": ["verdict", "worker"],
            "max_claims": 2,
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(resp["claimed"][0]["task_id"], warm_task);

    // 4. Only when BOTH `git:cloneable` AND `git-clone-on-demand-v1` are advertised can cold
    //    repos be assigned.
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos", "git:cloneable"],
            "repos": [warm_repo],
            "supported_kinds": ["verdict"],
            "max_claims": 1,
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert_eq!(resp["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(resp["claimed"][0]["board"], "docs");
    assert_eq!(resp["claimed"][0]["run"]["kind"], "verdict");
}

#[tokio::test]
async fn after_merge_deploy_does_not_block_pre_merge_and_review_cap_separates_post_merge() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    t.register(WORKER, Some(REPO), Some("main")).await;
    let reviewer = "t3:reviewer-backlog";
    let dispatch_agent = "dispatch:mac-pro";
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(reviewer),
            Some(json!({
                "id": reviewer,
                "runtime": "claude",
                "device": "mac-pro",
                "repo": REPO,
                "branch": "main",
            })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(dispatch_agent),
            Some(json!({
                "id": dispatch_agent,
                "runtime": "antigravity",
                "device": "mac-pro",
                "role": "coordinator",
                "repo": REPO,
                "branch": "main",
            })),
        )
        .await
        .0,
        200
    );
    // parallel_tasks=1 => pre-merge review_backlog_limit=3, post-merge deploy_backlog_limit=20.
    autopilot_board(&t, "proj", &[REPO], 1).await;
    let hb = json!({
        "os": "macos",
        "arch": "arm64",
        "capacity": { "weight_units": 12, "mem_gib": 32, "cpu_cores": 10 },
        "free_units": 12,
        "capabilities": ["os:macos", "deploy:upgrade-conf"],
        "runners": ["t3", "acp", "deterministic"],
        "repos": [REPO],
    });
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PUT",
            "/v1/devices/mac-pro/heartbeat",
            None,
            Some(hb)
        )
        .await
        .0,
        200
    );

    // Helper: create a task in `review` with a registered standing `review: pass` requiring
    // `after merge: deploy/upgrade.sh --yes`, optionally already marked merged.
    let make_review_task = |title: &str, pr_num: u32, merged: bool| {
        let t = &t;
        let tok = &tok;
        let title = title.to_owned();
        async move {
            let tid = t.task(WORKER, "proj", &title).await;
            t.claim(WORKER, &tid).await;
            let (s, body) = t.patch(WORKER, &tid, json!({ "status": "review" })).await;
            assert_eq!(s, 200, "{body}");
            let (s, run) = send_as(
                t,
                tok,
                "POST",
                "/v1/runs",
                None,
                Some(json!({
                    "task_id": tid,
                    "board": "proj",
                    "kind": "review",
                    "origin": "managed",
                    "device": "mac-pro",
                    "runner": "acp",
                    "agent_id": reviewer,
                })),
            )
            .await;
            assert_eq!(s, 200, "{run}");
            let rid = run["id"].as_str().unwrap();
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "running" })),
                )
                .await
                .0,
                200
            );
            let sha = format!("{:040x}", pr_num);
            let (s, note) = send_as(
                t,
                tok,
                "POST",
                &format!("/v1/tasks/{tid}/notes"),
                Some(reviewer),
                Some(json!({
                    "agent": reviewer,
                    "kind": "decision",
                    "text": format!(
                        "review: pass. Checked.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\nhead: {sha}\npr: https://github.com/o/r/pull/{pr_num}"
                    ),
                })),
            )
            .await;
            assert_eq!(s, 200, "{note}");
            let pass_id = note["id"].as_i64().unwrap();
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "succeeded" })),
                )
                .await
                .0,
                200
            );
            if merged {
                assert_eq!(
                    send_as(
                        t,
                        tok,
                        "POST",
                        &format!("/v1/tasks/{tid}/notes"),
                        Some(dispatch_agent),
                        Some(json!({
                            "agent": dispatch_agent,
                            "kind": "note",
                            "text": format!(
                                "note: merged; waiting for after-merge checks (pass #{pass_id}):\npr: https://github.com/o/r/pull/{pr_num}\ncommit: {sha}\nbase: main\nleft: deploy/upgrade.sh --yes"
                            ),
                        })),
                    )
                    .await
                    .0,
                    200
                );
            }
            tid
        }
    };

    // 1. Create 3 already-merged tasks (at the old pre-merge review_backlog_limit=3) plus
    //    1 pre-merge passed PR and 1 ready worker task.
    let _m1 = make_review_task("Merged deploy 1", 101, true).await;
    let _m2 = make_review_task("Merged deploy 2", 102, true).await;
    let _m3 = make_review_task("Merged deploy 3", 103, true).await;
    let pre_merge = make_review_task("Pre-merge PR", 104, false).await;
    let ready_worker = t.task(WORKER, "proj", "New worker task").await;

    // Advance past deploy_batch_debounce_secs (300s) so the deploy train flushes even while
    // `pre_merge` is in flight.
    t.advance(TimeDelta::seconds(301));

    // 2. Claim both `after-merge-deploy` AND pre-merge `merge` AND `worker` in one pass:
    //    - `after-merge-deploy` holds `repo:<repo>:deploy`, NOT `repo:<repo>:merge`, so
    //      `pre_merge` claims `merge` concurrently!
    //    - The 3 merged deploy-waiting tasks do NOT trip pre-merge `review_backlog_limit` (3),
    //      so `ready_worker` STILL claims `worker`!
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 12,
            "runners": ["t3", "acp", "deterministic"],
            "capabilities": ["os:macos", "deploy:upgrade-conf"],
            "repos": [REPO],
            "supported_kinds": ["merge", "worker"],
            "max_claims": 4,
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    let claimed = resp["claimed"].as_array().unwrap();
    let has_deploy = claimed.iter().any(|c| {
        c["run"]["kind"] == "merge"
            && c["run"]["title"]
                .as_str()
                .unwrap_or("")
                .starts_with("after-merge-deploy ")
    });
    let has_pre_merge = claimed
        .iter()
        .any(|c| c["run"]["kind"] == "merge" && c["task_id"].as_str() == Some(pre_merge.as_str()));
    let has_worker = claimed.iter().any(|c| {
        c["run"]["kind"] == "worker" && c["task_id"].as_str() == Some(ready_worker.as_str())
    });
    assert!(
        has_deploy && has_pre_merge,
        "after-merge-deploy must not block pre-merge PR merge on repo:<repo>:merge: {resp}"
    );
    assert!(
        has_worker,
        "3 already-merged deploy-waiting tasks must not pause new workers under pre-merge review_backlog_limit=3: {resp}"
    );

    // 3. Once post-merge deploy-waiting tasks hit deploy_backlog_limit (20 for parallel_tasks=1,
    //    deploy_batch_max_size=10), new workers ARE paused with a distinct deploy-backlog hold.
    let worker_run_id = claimed
        .iter()
        .find(|c| c["run"]["kind"] == "worker")
        .unwrap()["run"]["id"]
        .as_str()
        .unwrap();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{worker_run_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    for idx in 4..=20 {
        let _ = make_review_task(&format!("Merged deploy {idx}"), 100 + idx, true).await;
    }
    let (s, held) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 12,
            "runners": ["t3"],
            "capabilities": ["os:macos"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1,
        }),
    )
    .await;
    assert_eq!(s, 200, "{held}");
    assert!(
        held["claimed"].as_array().unwrap().is_empty(),
        "20 merged deploy-waiting tasks must pause new workers: {held}"
    );
    let holds = held["holds_summary"].as_array().unwrap();
    assert!(
        holds.iter().any(|h| h["detail"]
            .as_str()
            .unwrap_or("")
            .contains("merged tasks wait for deploy (limit 20)")),
        "expected deploy-backlog hold detail: {held}"
    );
}

#[tokio::test]
async fn serialized_pre_merge_head_blocks_sibling_stampede_polls_fast_and_releases_on_fail_or_timeout()
 {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    t.register(WORKER, Some(REPO), Some("main")).await;
    let reviewer = "t3:reviewer-mqueue";
    let dispatch_agent = "dispatch:mac-pro";
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(reviewer),
            Some(json!({
                "id": reviewer,
                "runtime": "claude",
                "device": "mac-pro",
                "repo": REPO,
                "branch": "main",
            })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(dispatch_agent),
            Some(json!({
                "id": dispatch_agent,
                "runtime": "antigravity",
                "device": "mac-pro",
                "role": "coordinator",
                "repo": REPO,
                "branch": "main",
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "mqueue", &[REPO], 2).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PUT",
            "/v1/devices/mac-pro/heartbeat",
            None,
            Some(json!({
                "os": "macos",
                "arch": "arm64",
                "capacity": { "weight_units": 12, "mem_gib": 32, "cpu_cores": 10 },
                "free_units": 12,
                "capabilities": ["os:macos"],
                "runners": ["t3", "acp", "deterministic"],
                "repos": [REPO],
            })),
        )
        .await
        .0,
        200
    );

    let make_passed_task = |title: &str| {
        let t = &t;
        let tok = &tok;
        let title = title.to_owned();
        async move {
            let tid = t.task(WORKER, "mqueue", &title).await;
            t.claim(WORKER, &tid).await;
            assert_eq!(
                t.patch(WORKER, &tid, json!({ "status": "review" })).await.0,
                200
            );
            let (s, run) = send_as(
                t,
                tok,
                "POST",
                "/v1/runs",
                None,
                Some(json!({
                    "task_id": tid,
                    "board": "mqueue",
                    "kind": "review",
                    "origin": "managed",
                    "device": "mac-pro",
                    "runner": "acp",
                    "agent_id": reviewer,
                })),
            )
            .await;
            assert_eq!(s, 200, "{run}");
            let rid = run["id"].as_str().unwrap();
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "running" })),
                )
                .await
                .0,
                200
            );
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "POST",
                    &format!("/v1/tasks/{tid}/notes"),
                    Some(reviewer),
                    Some(json!({
                        "agent": reviewer,
                        "kind": "decision",
                        "text": "review: pass. Clean.\npr: https://github.com/o/r/pull/10",
                    })),
                )
                .await
                .0,
                200
            );
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "succeeded" })),
                )
                .await
                .0,
                200
            );
            tid
        }
    };

    let t1 = make_passed_task("PR 1").await;
    let t2 = make_passed_task("PR 2").await;
    let t3 = make_passed_task("PR 3").await;

    let claim_merge = || {
        json!({
            "device": "mac-pro",
            "free_units": 12,
            "runners": ["deterministic"],
            "capabilities": ["os:macos"],
            "repos": [REPO],
            "supported_kinds": ["merge"],
            "max_claims": 3,
        })
    };

    // 1. t1 claims merge, updates its branch from main, and parks in waiting_external with
    //    `branch_updated: true`. Sibling t2/t3 MUST NOT be dispatched while t1 waits on CI!
    let (s, c1) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c1}");
    assert_eq!(c1["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(c1["claimed"][0]["task_id"], t1);
    let r1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    let first_at = t.state.now().to_rfc3339();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "updated PR branch from base; waiting for checks",
                    "branch_updated": true,
                    "pr_head_sha": "aaa111",
                    "poll_count": 1,
                    "first_deferred_at": first_at
                }
            })),
        )
        .await
        .0,
        200
    );
    let (s, blocked) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{blocked}");
    assert!(
        blocked["claimed"].as_array().unwrap().is_empty(),
        "sibling PRs must wait while branch_updated head t1 runs CI: {blocked}"
    );

    // 2. Even at poll_count=3 ("checks still pending" with branch_updated: true), t1 re-polls
    //    in 60s (NOT 300s!) because siblings t2/t3 are queued behind it.
    t.advance(TimeDelta::seconds(60));
    let (s, c1b) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c1b}");
    assert_eq!(c1b["claimed"][0]["task_id"], t1);
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "checks still pending",
                    "branch_updated": true,
                    "pr_head_sha": "bbb222",
                    "poll_count": 3,
                    "first_deferred_at": first_at
                }
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(59));
    assert!(
        claim_as(&t, &tok, claim_merge()).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "active head stays in 60s cooldown at 59s and still holds siblings"
    );
    t.advance(TimeDelta::seconds(1));
    let (s, c1c) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c1c}");
    assert_eq!(
        c1c["claimed"][0]["task_id"], t1,
        "poll_count=3 active head with queued siblings must re-poll at 60s, not 300s: {c1c}"
    );

    // 3. When t1's checks FAIL (clearing branch_updated), t2 immediately advances!
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "checks failed on bbb222: rust",
                    "pr_head_sha": "bbb222",
                    "poll_count": 4,
                    "first_deferred_at": first_at
                }
            })),
        )
        .await
        .0,
        200
    );
    let (s, c2) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c2}");
    assert_eq!(
        c2["claimed"][0]["task_id"], t2,
        "t2 must immediately claim merge once t1 checks fail: {c2}"
    );
    let r2 = c2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r2}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    let t2_first = t.state.now().to_rfc3339();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r2}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "updated PR branch from base; waiting for checks",
                    "branch_updated": true,
                    "pr_head_sha": "ccc333",
                    "poll_count": 1,
                    "first_deferred_at": t2_first
                }
            })),
        )
        .await
        .0,
        200
    );

    // 4. Safety valve: if t2 stays parked past 25 minutes without merging, sibling PRs can advance.
    //    First cancel t1's failed wait and close t1 so t3 is the sole waiting sibling behind t2.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/runs/{r1}/cancel"),
            None,
            Some(json!({ "reason": "done" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.done(WORKER, &t1, check(0)).await.0.as_u16(), 200);
    t.advance(TimeDelta::minutes(26));
    let (s, c3) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c3}");
    let claimed_ids: Vec<&str> = c3["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["task_id"].as_str())
        .collect();
    assert!(
        claimed_ids.contains(&t3.as_str()) || claimed_ids.contains(&t2.as_str()),
        "safety valve must unblock merge queue after 25m: {c3}"
    );
    if !claimed_ids.contains(&t3.as_str()) {
        let r2_id = c3["claimed"][0]["run"]["id"].as_str().unwrap();
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{r2_id}"),
                None,
                Some(json!({ "state": "running" })),
            )
            .await
            .0,
            200
        );
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{r2_id}"),
                None,
                Some(json!({
                    "state": "waiting_external",
                    "outcome": {
                        "status": "deferred",
                        "reason": "checks still pending",
                        "branch_updated": true,
                        "pr_head_sha": "ccc333",
                        "poll_count": 2,
                        "first_deferred_at": t2_first
                    }
                })),
            )
            .await
            .0,
            200
        );
        let (s, c3b) = claim_as(&t, &tok, claim_merge()).await;
        assert_eq!(s, 200, "{c3b}");
        assert_eq!(
            c3b["claimed"][0]["task_id"], t3,
            "t3 must advance once t2 exceeds 25m active-head safety valve: {c3b}"
        );
    }
}

#[tokio::test]
async fn computing_mergeability_uses_short_cooldown_without_starving_p1_behind_p2() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    let reviewer = "antigravity:judge";
    t.register(WORKER, Some(REPO), None).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(reviewer),
            Some(json!({
                "id": reviewer,
                "runtime": "antigravity",
                "device": "mac-pro",
                "repo": REPO,
                "branch": "main",
            })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/admin/devices/mac-pro",
            Some(json!({ "role": "runner", "taints": [] })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    autopilot_board(&t, "mqueue", &[REPO], 2).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PUT",
            "/v1/devices/mac-pro/heartbeat",
            None,
            Some(json!({
                "os": "macos",
                "arch": "arm64",
                "capacity": { "weight_units": 12, "mem_gib": 32, "cpu_cores": 10 },
                "free_units": 12,
                "capabilities": ["os:macos"],
                "runners": ["t3", "acp", "deterministic"],
                "repos": [REPO],
            })),
        )
        .await
        .0,
        200
    );

    let make_passed_task = |title: &str, priority: &str| {
        let t = &t;
        let tok = &tok;
        let title = title.to_owned();
        let priority = priority.to_owned();
        async move {
            let tid = t.task(WORKER, "mqueue", &title).await;
            assert_eq!(
                t.patch(WORKER, &tid, json!({ "priority": priority }))
                    .await
                    .0,
                200
            );
            t.claim(WORKER, &tid).await;
            assert_eq!(
                t.patch(WORKER, &tid, json!({ "status": "review" })).await.0,
                200
            );
            let (s, run) = send_as(
                t,
                tok,
                "POST",
                "/v1/runs",
                None,
                Some(json!({
                    "task_id": tid,
                    "board": "mqueue",
                    "kind": "review",
                    "origin": "managed",
                    "device": "mac-pro",
                    "runner": "acp",
                    "agent_id": reviewer,
                })),
            )
            .await;
            assert_eq!(s, 200, "{run}");
            let rid = run["id"].as_str().unwrap();
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "running" })),
                )
                .await
                .0,
                200
            );
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "POST",
                    &format!("/v1/tasks/{tid}/notes"),
                    Some(reviewer),
                    Some(json!({
                        "agent": reviewer,
                        "kind": "decision",
                        "text": "review: pass. Clean.\npr: https://github.com/o/r/pull/10",
                    })),
                )
                .await
                .0,
                200
            );
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "succeeded" })),
                )
                .await
                .0,
                200
            );
            tid
        }
    };

    let p1 = make_passed_task("Older P1 PR", "p1").await;
    let p2 = make_passed_task("Newer P2 PR", "p2").await;

    let claim_merge = || {
        json!({
            "device": "mac-pro",
            "free_units": 12,
            "runners": ["deterministic"],
            "capabilities": ["os:macos"],
            "repos": [REPO],
            "supported_kinds": ["merge"],
            "max_claims": 1,
        })
    };

    // 1. Both p1 and p2 poll right after a base merge: p1 (even with poll_count=4) defers on
    //    transient UNKNOWN mergeability; p2 defers on generic pending with poll_count=1 (60s).
    let (s, c1) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c1}");
    assert_eq!(c1["claimed"][0]["task_id"], p1);
    let r1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    let first_at = t.state.now().to_rfc3339();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "waiting for GitHub to compute PR mergeability",
                    "pr_head_sha": "aaa111",
                    "poll_count": 4,
                    "unknown_polls": 1,
                    "first_deferred_at": first_at
                }
            })),
        )
        .await
        .0,
        200
    );

    let (s, c2) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c2}");
    assert_eq!(c2["claimed"][0]["task_id"], p2);
    let r2 = c2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r2}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r2}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "checks still pending",
                    "pr_head_sha": "bbb222",
                    "poll_count": 1,
                    "first_deferred_at": first_at
                }
            })),
        )
        .await
        .0,
        200
    );

    // At +14s, both are still in cooldown.
    t.advance(TimeDelta::seconds(14));
    assert!(
        claim_as(&t, &tok, claim_merge()).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // At +15s, p1 wakes FIRST (short 15s computing-mergeability cooldown, NOT 300s backoff!)
    // while p2 stays in its 60s cooldown.
    t.advance(TimeDelta::seconds(1));
    let (s, c1b) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c1b}");
    assert_eq!(
        c1b["claimed"][0]["task_id"], p1,
        "p1 with computing-mergeability reason must wake at 15s despite poll_count=4: {c1b}"
    );

    // 2. Persistent UNKNOWN backs off via unknown_polls (e.g., unknown_polls=4 -> 300s) and
    //    if an active branch_updated head transiently hits computing-mergeability, it keeps
    //    holding the single-file merge queue even after p2's 60s cooldown expires at t=60s.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "waiting for GitHub to compute PR mergeability",
                    "branch_updated": true,
                    "pr_head_sha": "aaa111",
                    "poll_count": 1,
                    "unknown_polls": 4,
                    "first_deferred_at": first_at
                }
            })),
        )
        .await
        .0,
        200
    );
    // Advance +50s to t=65s: p2's 60s cooldown expired at t=60s, while p1's unknown_polls=4
    // cooldown is 300s (until t=315s). Neither may claim because p1 holds the serialized head.
    t.advance(TimeDelta::seconds(50));
    assert!(
        claim_as(&t, &tok, claim_merge()).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "branch_updated head on computing-mergeability must keep serializing p2 past p2's 60s cooldown, and unknown_polls=4 must stay backed off until 300s"
    );

    // At t=315s (300s after p1 parked at t=15s), p1 wakes again.
    t.advance(TimeDelta::seconds(250));
    let (s, c1c) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c1c}");
    assert_eq!(
        c1c["claimed"][0]["task_id"], p1,
        "p1 with unknown_polls=4 must wake at 300s backoff: {c1c}"
    );
}

#[tokio::test]
async fn load_spread_yields_to_less_loaded_peer_records_trail_hold_and_never_strands() {
    let t = T::new();
    let tok_a = create_device(&t, "runner-a").await;
    let tok_b = create_device(&t, "runner-b").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "fleet", &[REPO], 4).await;

    // Configure same-tier heterogeneous runners (24u vs 8u, both pref=20) so LeastAllocated
    // spreading distributes work proportionally within the primary tier.
    for (dev, pref) in [("runner-a", 20), ("runner-b", 20)] {
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/admin/devices/{dev}"),
                Some(json!({ "preference": pref })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{v}");
    }
    let hb = |units: u32, free: u32| {
        json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": units, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": free,
            "capabilities": [],
            "runners": ["acp", "deterministic", "t3"],
            "repos": [REPO],
            "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1"]
        })
    };
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(24, 24)),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8)),
        )
        .await
        .0,
        200
    );

    let mut tasks = Vec::new();
    for i in 1..=6 {
        tasks.push(t.task(WORKER, "fleet", &format!("Fleet task {i}")).await);
    }

    // 1. Both runners at 100% free: runner-a claims task 1 (drops to 22/24 = 91.7%).
    let (s, c1) = claim_as(&t, &tok_a, default_claim_body("runner-a", 24, &[REPO])).await;
    assert_eq!(s, 200, "{c1}");
    assert_eq!(c1["claimed"].as_array().unwrap().len(), 1);
    let r1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 2. Immediately in the same tick, runner-a calls again (22/24 = 91.7% < runner-b 8/8 = 100%):
    //    runner-a yields with `load_spread` instead of vacuuming the queue!
    let (s, c2) = claim_as(&t, &tok_a, default_claim_body("runner-a", 22, &[REPO])).await;
    assert_eq!(s, 200, "{c2}");
    assert!(
        c2["claimed"].as_array().unwrap().is_empty(),
        "runner-a must yield when idle runner-b has higher free ratio: {c2}"
    );
    let holds = c2["holds_summary"].as_array().unwrap();
    let ls_hold = holds
        .iter()
        .find(|h| h["reason"] == "load_spread")
        .unwrap_or_else(|| panic!("expected load_spread hold summary: {c2}"));
    let detail = ls_hold["detail"].as_str().unwrap();
    assert!(
        detail.contains("runner-a") && detail.contains("runner-b"),
        "Trail Rule hold detail must name both devices and ratios: {detail}"
    );
    let hold_count_1 = t.count(
        "SELECT COUNT(*) FROM scheduler_holds WHERE reason = 'load_spread' AND conflict_key IS NULL",
    );
    assert!(
        hold_count_1 >= 1,
        "Trail Rule must persist load_spread hold in scheduler_holds"
    );

    // 3. Repeat poll 10s later still yields and deduplicates `scheduler_holds` (once per cause).
    t.advance(TimeDelta::seconds(10));
    let (s, c2b) = claim_as(&t, &tok_a, default_claim_body("runner-a", 22, &[REPO])).await;
    assert_eq!(s, 200, "{c2b}");
    assert!(c2b["claimed"].as_array().unwrap().is_empty());
    let hold_count_2 = t.count("SELECT COUNT(*) FROM scheduler_holds WHERE reason = 'load_spread'");
    assert_eq!(
        hold_count_2, hold_count_1,
        "load_spread holds must deduplicate within the grace window"
    );

    // 4. runner-b (8/8 = 100% > runner-a 22/24 = 91.7%) claims task 2 and drops to 6/8 = 75%.
    let (s, cb1) = claim_as(&t, &tok_b, default_claim_body("runner-b", 8, &[REPO])).await;
    assert_eq!(s, 200, "{cb1}");
    assert_eq!(cb1["claimed"].as_array().unwrap().len(), 1);
    let rb1 = cb1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 5. runner-b's second claim (6/8 = 75% < runner-a 22/24 = 91.7%) yields back to runner-a!
    let (s, cb2) = claim_as(&t, &tok_b, default_claim_body("runner-b", 6, &[REPO])).await;
    assert_eq!(s, 200, "{cb2}");
    assert!(
        cb2["claimed"].as_array().unwrap().is_empty(),
        "runner-b at 75% must yield to runner-a at 91.7%: {cb2}"
    );
    assert!(
        cb2["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "load_spread"),
        "{cb2}"
    );

    // 6. Multi-claim burst (`max_claims = 4`, workers only) from runner-a at 22/24 (91.7%) vs
    //    runner-b at 6/8 (75%): runner-a claims 2 more workers (dropping to 18/24 = 75%), then
    //    parallel_tasks=4 caps workers (3 on runner-a, 1 on runner-b — exact 24:8 ratio!).
    let mut burst_req = default_claim_body("runner-a", 22, &[REPO]);
    burst_req["supported_kinds"] = json!(["worker"]);
    burst_req["max_claims"] = json!(4);
    let (s, c_burst) = claim_as(&t, &tok_a, burst_req).await;
    assert_eq!(s, 200, "{c_burst}");
    assert_eq!(
        c_burst["claimed"].as_array().unwrap().len(),
        2,
        "runner-a should fill up to parallel_tasks=4 proportionally (3 on 24u, 1 on 8u): {c_burst}"
    );

    // Complete runner-b's run (`leased -> running -> succeeded`) so parallel_tasks has 1 slot free,
    // and make runner-b appear idle (fresh heartbeat 8/8) while runner-a is at 18/24 = 75%, then
    // verify the 75s anti-stranding grace window lets runner-a claim even if runner-b stops polling.
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok_b,
                "PATCH",
                &format!("/v1/runs/{rb1}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(5));
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8)),
        )
        .await
        .0,
        200
    );
    // First poll: runner-a (18/24 = 75%) yields remaining ready tasks to idle runner-b (8/8 = 100%).
    let (s, cy) = claim_as(&t, &tok_a, default_claim_body("runner-a", 18, &[REPO])).await;
    assert_eq!(s, 200, "{cy}");
    assert!(cy["claimed"].as_array().unwrap().is_empty(), "{cy}");

    // Advance 76s while keeping runner-b heartbeating (simulating a locally-holding peer).
    // Anti-stranding grace expires -> runner-a claims so work is never stranded!
    t.advance(TimeDelta::seconds(76));
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8)),
        )
        .await
        .0,
        200
    );
    let (s, c_rescue) = claim_as(&t, &tok_a, default_claim_body("runner-a", 18, &[REPO])).await;
    assert_eq!(s, 200, "{c_rescue}");
    assert_eq!(
        c_rescue["claimed"].as_array().unwrap().len(),
        1,
        "runner-a must claim once 75s anti-stranding grace elapses: {c_rescue}"
    );
}

#[tokio::test]
async fn load_spread_respects_soft_taints_affinity_repo_spawn_backoff_drain_stale_and_no_livelock()
{
    let t = T::new();
    let tok_a = create_device(&t, "runner-a").await;
    let tok_b = create_device(&t, "runner-b").await;
    let repo_only_a = "github.com/example/only-on-a";
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "shared", &[REPO], 4).await;
    autopilot_board(&t, "exclusive", &[repo_only_a], 2).await;

    // Give runner-b `weight=heavy:PreferNoSchedule` (matching production Air config).
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/runner-b",
            Some(json!({
                "taints": [{ "key": "weight", "value": "heavy", "effect": "prefer_no_schedule" }]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let hb = |units: u32, free: u32, repos: &[&str]| {
        json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": units, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": free,
            "capabilities": [],
            "runners": ["acp", "deterministic", "t3"],
            "repos": repos,
            "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1"]
        })
    };
    // Give runner-a 1 active managed run (2u on an unrelated board) so it has active load
    // (10/12 = 83.3%) while runner-b is idle (0 active, 8/8 = 100%, or 6/8 = 75% with reserve).
    autopilot_board(&t, "bg-load", &[repo_only_a], 2).await;
    let bg_task = t.task(WORKER, "bg-load", "Background run on A").await;
    let (s, bg_run) = send_as(
        &t,
        &tok_a,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": bg_task,
            "board": "bg-load",
            "kind": "worker",
            "device": "runner-a",
            "runner": "acp",
            "cost_units": 2,
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{bg_run}");
    let bg_run_id = bg_run["id"].as_str().unwrap().to_owned();

    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 10, &[REPO, repo_only_a])),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 6, &[REPO])),
        )
        .await
        .0,
        200
    );

    // Baseline check: a normal standard task on shared REPO DOES yield to idle runner-b even
    // though runner-b's reserve-adjusted free ratio (6/8 = 75%) is below runner-a (10/12 = 83%)!
    let spread_probe = t
        .task(WORKER, "shared", "Shared probe yields to idle B")
        .await;
    let (s, c_probe) = claim_as(
        &t,
        &tok_a,
        default_claim_body("runner-a", 10, &[REPO, repo_only_a]),
    )
    .await;
    assert_eq!(s, 200, "{c_probe}");
    assert!(
        c_probe["claimed"].as_array().unwrap().is_empty()
            && c_probe["holds_summary"]
                .as_array()
                .unwrap()
                .iter()
                .any(|h| h["reason"] == "load_spread"),
        "busy runner-a must yield shared task to idle runner-b even with fixed reserve_runs: {c_probe}"
    );
    assert_eq!(t.claim(WORKER, &spread_probe).await.0, 200);
    assert_eq!(
        t.done(WORKER, &spread_probe, check(0)).await.0.as_u16(),
        200
    );

    // 1. Heavy task (4u): runner-b has `weight=heavy:PreferNoSchedule`, so runner-a does NOT yield.
    let heavy_task = t
        .task_with(
            WORKER,
            json!({ "board": "shared", "title": "Heavy build", "weight": "heavy" }),
        )
        .await;
    let (s, c_heavy) = claim_as(
        &t,
        &tok_a,
        default_claim_body("runner-a", 10, &[REPO, repo_only_a]),
    )
    .await;
    assert_eq!(s, 200, "{c_heavy}");
    assert_eq!(
        c_heavy["claimed"][0]["task_id"], heavy_task,
        "runner-a must not yield heavy task to soft-tainted runner-b: {c_heavy}"
    );
    let r_heavy = c_heavy["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok_a,
                "PATCH",
                &format!("/v1/runs/{r_heavy}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(t.claim(WORKER, &heavy_task).await.0, 200);
    assert_eq!(t.done(WORKER, &heavy_task, check(0)).await.0.as_u16(), 200);

    // 2. Explicit `affinity.prefer_device = "runner-a"`: runner-a does NOT yield.
    let aff_task = t
        .task_with(
            WORKER,
            json!({
                "board": "shared",
                "title": "Pinned to A",
                "affinity": { "prefer_device": "runner-a" }
            }),
        )
        .await;
    let (s, c_aff) = claim_as(
        &t,
        &tok_a,
        default_claim_body("runner-a", 10, &[REPO, repo_only_a]),
    )
    .await;
    assert_eq!(s, 200, "{c_aff}");
    assert_eq!(
        c_aff["claimed"][0]["task_id"], aff_task,
        "runner-a must not yield task with prefer_device=runner-a: {c_aff}"
    );
    let r_aff = c_aff["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok_a,
                "PATCH",
                &format!("/v1/runs/{r_aff}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(t.claim(WORKER, &aff_task).await.0, 200);
    assert_eq!(t.done(WORKER, &aff_task, check(0)).await.0.as_u16(), 200);

    // 3. Repo exclusive to runner-a: runner-b lacks `repo_only_a`, so runner-a does NOT yield.
    let excl_task = t.task(WORKER, "exclusive", "Only on A").await;
    let (s, c_excl) = claim_as(
        &t,
        &tok_a,
        default_claim_body("runner-a", 10, &[REPO, repo_only_a]),
    )
    .await;
    assert_eq!(s, 200, "{c_excl}");
    assert_eq!(
        c_excl["claimed"][0]["task_id"], excl_task,
        "runner-a must not yield repo-exclusive task to peer lacking repo: {c_excl}"
    );
    let r_excl = c_excl["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok_a,
                "PATCH",
                &format!("/v1/runs/{r_excl}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(t.claim(WORKER, &excl_task).await.0, 200);
    assert_eq!(t.done(WORKER, &excl_task, check(0)).await.0.as_u16(), 200);

    // 4. Standard task on shared REPO when runner-b has a fast spawn failure on it:
    //    runner-a must NOT yield to backed-off runner-b!
    let bo_task = t.task(WORKER, "shared", "Backoff on B").await;
    let (s, failed_run) = send_as(
        &t,
        &tok_b,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": bo_task,
            "board": "shared",
            "kind": "worker",
            "device": "runner-b",
            "runner": "acp",
            "state": "leased"
        })),
    )
    .await;
    assert_eq!(s, 200, "{failed_run}");
    let fr_id = failed_run["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PATCH",
            &format!("/v1/runs/{fr_id}"),
            None,
            Some(json!({ "state": "failed" })),
        )
        .await
        .0,
        200
    );
    let (s, c_bo) = claim_as(&t, &tok_a, default_claim_body("runner-a", 10, &[REPO])).await;
    assert_eq!(s, 200, "{c_bo}");
    assert_eq!(
        c_bo["claimed"][0]["task_id"], bo_task,
        "runner-a must not yield to peer in spawn_backoff: {c_bo}"
    );
    let r_bo = c_bo["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok_a,
                "PATCH",
                &format!("/v1/runs/{r_bo}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(t.claim(WORKER, &bo_task).await.0, 200);
    assert_eq!(t.done(WORKER, &bo_task, check(0)).await.0.as_u16(), 200);

    // 5. Draining peer: runner-b draining -> runner-a claims immediately.
    let drain_task = t.task(WORKER, "shared", "When B drains").await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/runner-b",
            Some(json!({ "drain": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, c_dr) = claim_as(&t, &tok_a, default_claim_body("runner-a", 10, &[REPO])).await;
    assert_eq!(s, 200, "{c_dr}");
    assert_eq!(c_dr["claimed"][0]["task_id"], drain_task);
    let r_dr = c_dr["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok_a,
                "PATCH",
                &format!("/v1/runs/{r_dr}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(t.claim(WORKER, &drain_task).await.0, 200);
    assert_eq!(t.done(WORKER, &drain_task, check(0)).await.0.as_u16(), 200);
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/runner-b",
            Some(json!({ "drain": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // 6. Stale peer heartbeat (> device_stale_secs = 90s): runner-a claims immediately.
    let stale_task = t.task(WORKER, "shared", "When B is stale").await;
    t.advance(TimeDelta::seconds(95));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 10, &[REPO])),
        )
        .await
        .0,
        200
    );
    let (s, c_st) = claim_as(&t, &tok_a, default_claim_body("runner-a", 10, &[REPO])).await;
    assert_eq!(s, 200, "{c_st}");
    assert_eq!(c_st["claimed"][0]["task_id"], stale_task);
    let r_st = c_st["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok_a,
                "PATCH",
                &format!("/v1/runs/{r_st}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(t.claim(WORKER, &stale_task).await.0, 200);
    assert_eq!(t.done(WORKER, &stale_task, check(0)).await.0.as_u16(), 200);

    // 7. No livelock when both busy devices independently drop free_units before heartbeating:
    //    finish bg_run_id, give both devices 1 active run (2u) with stale 8/10 heartbeats, then
    //    both call with free_units=6 (interactive load). runner-a yields once (updating its stored
    //    free_units to 6); runner-b immediately sees runner-a at 6/10 == 6/10 and claims!
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{bg_run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    for (dev, tok, label) in [("runner-a", &tok_a, "bg-a"), ("runner-b", &tok_b, "bg-b")] {
        let tid = t.task(WORKER, "bg-load", label).await;
        let (s, _) = send_as(
            &t,
            tok,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": tid,
                "board": "bg-load",
                "kind": "worker",
                "device": dev,
                "runner": "acp",
                "cost_units": 2,
                "state": "running"
            })),
        )
        .await;
        assert_eq!(s, 200);
        assert_eq!(
            send_as(
                &t,
                tok,
                "PUT",
                &format!("/v1/devices/{dev}/heartbeat"),
                None,
                Some(hb(10, 8, &[REPO])),
            )
            .await
            .0,
            200
        );
    }
    let live_task = t.task(WORKER, "shared", "No livelock").await;
    let (s, ca_live) = claim_as(&t, &tok_a, default_claim_body("runner-a", 6, &[REPO])).await;
    assert_eq!(s, 200, "{ca_live}");
    assert!(ca_live["claimed"].as_array().unwrap().is_empty());
    let (s, cb_live) = claim_as(&t, &tok_b, default_claim_body("runner-b", 6, &[REPO])).await;
    assert_eq!(s, 200, "{cb_live}");
    assert_eq!(
        cb_live["claimed"][0]["task_id"], live_task,
        "runner-b must claim immediately once runner-a's free_units refreshed to 6/10: {cb_live}"
    );
}

#[tokio::test]
async fn load_spread_does_not_double_subtract_post_heartbeat_claims() {
    let t = T::new();
    let tok_a = create_device(&t, "runner-a").await;
    let tok_b = create_device(&t, "runner-b").await;
    let repo_a = "github.com/example/fleet-a";
    let repo_b = "github.com/example/fleet-b";
    let repo_c = "github.com/example/fleet-c";
    let all_repos = [repo_a, repo_b, repo_c];
    t.register(WORKER, Some(repo_a), None).await;
    // 3 boards x 3 distinct repos x parallel_tasks=4 = 12 worker slots (> burst size) so
    // neither parallel_tasks nor repo write-lock caps mask load-spread math.
    for (board, repo) in [
        ("fleet-a", repo_a),
        ("fleet-b", repo_b),
        ("fleet-c", repo_c),
    ] {
        autopilot_board(&t, board, &[repo], 4).await;
    }

    let hb = |units: u32, free: u32| {
        json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": units, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": free,
            "capabilities": [],
            "runners": ["acp", "deterministic", "t3"],
            "repos": all_repos,
            "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1"]
        })
    };
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(24, 24)),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8)),
        )
        .await
        .0,
        200
    );

    let boards = ["fleet-a", "fleet-b", "fleet-c"];
    for i in 0..12 {
        t.task(WORKER, boards[i % 3], &format!("Post-hb task {}", i + 1))
            .await;
    }

    // Advance strictly past heartbeat_at so every claimed run has created_at > heartbeat_at.
    t.advance(TimeDelta::seconds(10));

    // runner-a claims 1 worker (2u -> 22/24 = 91.7%); runner-b claims 1 worker (2u -> 6/8 = 75.0%).
    let (s, ca1) = claim_as(&t, &tok_a, default_claim_body("runner-a", 24, &all_repos)).await;
    assert_eq!(s, 200, "{ca1}");
    assert_eq!(ca1["claimed"].as_array().unwrap().len(), 1);
    let (s, cb1) = claim_as(&t, &tok_b, default_claim_body("runner-b", 8, &all_repos)).await;
    assert_eq!(s, 200, "{cb1}");
    assert_eq!(cb1["claimed"].as_array().unwrap().len(), 1);
    let rb1 = cb1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 1. Burst from runner-a at 22/24 (91.7%) vs runner-b at 6/8 (75.0%).
    //    runner-a should claim 3 workers (22->20->18->16, dropping to 16/24 = 66.7% < 75.0%)
    //    and then yield to runner-b (NOT double-subtract runner-b down to 4/8 = 50% and grab 6).
    let mut burst_a1 = default_claim_body("runner-a", 22, &all_repos);
    burst_a1["supported_kinds"] = json!(["worker"]);
    burst_a1["max_claims"] = json!(8);
    let (s, c_burst1) = claim_as(&t, &tok_a, burst_a1).await;
    assert_eq!(s, 200, "{c_burst1}");
    assert_eq!(
        c_burst1["claimed"].as_array().unwrap().len(),
        3,
        "runner-a must yield once free ratio drops below runner-b's true 6/8 (75%): {c_burst1}"
    );
    let ls1 = c_burst1["holds_summary"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["reason"] == "load_spread")
        .unwrap_or_else(|| panic!("expected load_spread hold summary: {c_burst1}"));
    assert!(
        ls1["detail"].as_str().unwrap().contains("6/8u free, 75%"),
        "peer free ratio must reflect 6/8 (not double-subtracted 4/8): {ls1}"
    );

    // 2. runner-b (6/8 = 75% > runner-a 16/24 = 66.7%) claims a 2nd worker -> 4/8 = 50%.
    //    That is 50% of runner-b's capacity claimed after heartbeat_at: double-subtraction
    //    would compute effective_free = 4 - 4 = 0 and drop runner-b from online_peers!
    let (s, cb2) = claim_as(&t, &tok_b, default_claim_body("runner-b", 6, &all_repos)).await;
    assert_eq!(s, 200, "{cb2}");
    assert_eq!(cb2["claimed"].as_array().unwrap().len(), 1);
    let rb2 = cb2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // runner-a bursts again from 16/24 (66.7%) vs runner-b at 4/8 (50.0%):
    // should claim 3 workers (16->14->12->10, dropping to 10/24 = 41.7% < 50.0%) and yield.
    let mut burst_a2 = default_claim_body("runner-a", 16, &all_repos);
    burst_a2["supported_kinds"] = json!(["worker"]);
    burst_a2["max_claims"] = json!(8);
    let (s, c_burst2) = claim_as(&t, &tok_a, burst_a2).await;
    assert_eq!(s, 200, "{c_burst2}");
    assert_eq!(
        c_burst2["claimed"].as_array().unwrap().len(),
        3,
        "runner-b at 4/8 (50%) must stay in online_peers and halt runner-a's burst: {c_burst2}"
    );
    let ls2 = c_burst2["holds_summary"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["reason"] == "load_spread")
        .unwrap_or_else(|| panic!("expected load_spread hold summary: {c_burst2}"));
    assert!(
        ls2["detail"].as_str().unwrap().contains("4/8u free, 50%"),
        "peer free ratio must reflect 4/8 (not dropped at 0/8): {ls2}"
    );

    // 3. Heartbeat staleness remains strictly heartbeat-driven: advance 85s so total elapsed
    //    since runner-b's t=0 heartbeat is 95s (> 90s device_stale_secs), even though runner-b's
    //    claim refreshed free_units_updated_at at t=10s (85s ago). runner-a must claim immediately.
    t.advance(TimeDelta::seconds(85));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(24, 10)),
        )
        .await
        .0,
        200
    );
    let (s, c_stale) = claim_as(&t, &tok_a, default_claim_body("runner-a", 10, &all_repos)).await;
    assert_eq!(s, 200, "{c_stale}");
    assert_eq!(
        c_stale["claimed"].as_array().unwrap().len(),
        1,
        "staleness must remain heartbeat-driven even after free_units refresh: {c_stale}"
    );

    // 4. Runs created via POST /v1/runs *after* free_units_updated_at are still subtracted once.
    //    Finish runner-b's earlier runs, refresh runner-b to 8/8 at t=95s, advance 5s, and create
    //    a 6u managed run on runner-b (true free = 2/8 = 25%). runner-a at 8/24 = 33.3% > 25%
    //    must claim immediately instead of seeing stale 8/8 = 100% on runner-b.
    for rid in [&rb1, &rb2] {
        for st in ["running", "succeeded"] {
            assert_eq!(
                send_as(
                    &t,
                    &tok_b,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": st })),
                )
                .await
                .0,
                200
            );
        }
    }
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8)),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(5));
    let bg_tid = t.task(WORKER, "fleet-a", "External post-hb run").await;
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": bg_tid,
                "board": "fleet-a",
                "kind": "worker",
                "device": "runner-b",
                "runner": "acp",
                "cost_units": 6,
                "state": "running"
            })),
        )
        .await
        .0,
        200
    );
    let (s, c_post_run) = claim_as(&t, &tok_a, default_claim_body("runner-a", 8, &all_repos)).await;
    assert_eq!(s, 200, "{c_post_run}");
    assert_eq!(
        c_post_run["claimed"].as_array().unwrap().len(),
        1,
        "post-heartbeat POST /v1/runs must still be subtracted once from runner-b's free_units: {c_post_run}"
    );
}

#[tokio::test]
async fn load_spread_does_not_fall_through_to_lower_priority_stale_hold_or_record_shadowed_holds() {
    let t = T::new();
    let tok_a = create_device(&t, "runner-a").await;
    let tok_b = create_device(&t, "runner-b").await;
    t.register(WORKER, Some(REPO), None).await;
    // parallel_tasks = 3 matching production incident: 2 active slots, 1 free slot.
    autopilot_board(&t, "alpha", &[REPO], 3).await;

    let hb = |units: u32, free: u32| {
        json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": units, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": free,
            "capabilities": [],
            "runners": ["acp", "deterministic", "t3"],
            "repos": [REPO],
            "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1"]
        })
    };

    // Fill 2 of 3 parallel_tasks slots on `alpha` with active managed worker runs on runner-a
    // (taking 4u of 12u; runner-a reports 2/12 = 16.7% free due to interactive load, while
    // runner-b is idle at 8/8 = 100% free).
    let mut active_run_ids = Vec::new();
    for i in 1..=2 {
        let tid = t
            .task_with(
                WORKER,
                json!({ "board": "alpha", "title": format!("Active slot {i}"), "priority": "p2" }),
            )
            .await;
        let (s, run) = send_as(
            &t,
            &tok_a,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": tid,
                "board": "alpha",
                "kind": "worker",
                "device": "runner-a",
                "runner": "acp",
                "cost_units": 2,
                "state": "running",
                "conflict_keys": [{ "key": format!("repo:{REPO}:write"), "max": 3 }]
            })),
        )
        .await;
        assert_eq!(s, 200, "{run}");
        active_run_ids.push(run["id"].as_str().unwrap().to_owned());
    }
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 2)),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8)),
        )
        .await
        .0,
        200
    );

    // 1. Seed a genuine `load_spread` hold on a p3 task while it is the only ready candidate.
    let p3 = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "Low priority p3", "priority": "p3" }),
        )
        .await;
    let (s, c_seed) = claim_as(&t, &tok_a, default_claim_body("runner-a", 2, &[REPO])).await;
    assert_eq!(s, 200, "{c_seed}");
    assert!(
        c_seed["claimed"].as_array().unwrap().is_empty(),
        "initial poll must yield p3 to idle runner-b: {c_seed}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{p3}' AND reason = 'load_spread'"
        )),
        1,
        "p3 should have exactly 1 seeded load_spread hold"
    );

    // 2. Advance 90s (> PEER_YIELD_GRACE_MS = 75s, < PEER_YIELD_WINDOW_MS = 600s) so p3's
    //    earlier load_spread hold has elapsed grace, while keeping both peers online.
    t.advance(TimeDelta::seconds(90));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 2)),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8)),
        )
        .await
        .0,
        200
    );

    // 3. Two fresh p2 tasks (rank 1 and rank 2) become eligible on the same board.
    let p2_r1 = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "Top p2 rank 1", "priority": "p2" }),
        )
        .await;
    let p2_r2 = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "Next p2 rank 2", "priority": "p2" }),
        )
        .await;
    t.ok(
        "POST",
        "/v1/boards/alpha/rank",
        Some(WORKER),
        Some(json!({ "agent": WORKER, "tasks": [p2_r1, p2_r2, p3] })),
    )
    .await;

    // 4. Busier runner-a polls: it MUST yield p2_r1 and MUST NOT fall through to p3 (whose
    //    stale grace elapsed) and steal alpha's 3rd parallel_tasks slot. Nor may it record
    //    premature load_spread holds for shadowed lower-ranked candidates (p2_r2 or p3).
    let (s, c_yield) = claim_as(&t, &tok_a, default_claim_body("runner-a", 2, &[REPO])).await;
    assert_eq!(s, 200, "{c_yield}");
    assert!(
        c_yield["claimed"].as_array().unwrap().is_empty(),
        "runner-a must not fall through to stale-grace p3 after yielding p2_r1: {c_yield}"
    );
    let ls_hold = c_yield["holds_summary"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["reason"] == "load_spread")
        .unwrap_or_else(|| panic!("expected load_spread hold summary for p2_r1: {c_yield}"));
    assert_eq!(
        ls_hold["count"], 1,
        "only top yielded p2_r1 should be held: {c_yield}"
    );
    assert!(
        ls_hold["detail"].as_str().unwrap().contains(&p2_r1),
        "load_spread detail should name top yielded p2_r1: {ls_hold}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{p2_r1}' AND reason = 'load_spread'"
        )),
        1,
        "p2_r1 must record its load_spread hold"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{p2_r2}' AND reason = 'load_spread'"
        )),
        0,
        "shadowed p2_r2 must not accumulate a premature load_spread hold behind p2_r1"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{p3}' AND reason = 'load_spread'"
        )),
        1,
        "shadowed p3 must not record an additional load_spread hold behind p2_r1"
    );

    // 5. Less-loaded runner-b polls and claims p2_r1 in the preserved 3rd parallel_tasks slot.
    let (s, c_peer) = claim_as(&t, &tok_b, default_claim_body("runner-b", 8, &[REPO])).await;
    assert_eq!(s, 200, "{c_peer}");
    assert_eq!(
        c_peer["claimed"].as_array().unwrap().len(),
        1,
        "runner-b should claim the yielded p2_r1 slot: {c_peer}"
    );
    assert_eq!(
        c_peer["claimed"][0]["task_id"], p2_r1,
        "runner-b must receive p2_r1: {c_peer}"
    );

    // 6. Free one of runner-a's initial active slots so 1 slot is open again, with p2_r2 (never
    //    held yet!) and stale-grace p3 ready. runner-a (now 4/12 = 33.3% vs runner-b 6/8 = 75%)
    //    must yield p2_r2 first (NOT steal with p3), and once p2_r2's own 75s grace elapses,
    //    anti-stranding must rescue p2_r2 (NOT p3).
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{}", active_run_ids[0]),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, c_yield2) = claim_as(&t, &tok_a, default_claim_body("runner-a", 4, &[REPO])).await;
    assert_eq!(s, 200, "{c_yield2}");
    assert!(
        c_yield2["claimed"].as_array().unwrap().is_empty(),
        "runner-a must yield newly-top p2_r2 instead of claiming stale-grace p3: {c_yield2}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{p2_r2}' AND reason = 'load_spread'"
        )),
        1,
        "p2_r2 must start its fresh load_spread grace once it becomes top candidate"
    );

    t.advance(TimeDelta::seconds(76));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 4)),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 6)),
        )
        .await
        .0,
        200
    );
    let (s, c_rescue) = claim_as(&t, &tok_a, default_claim_body("runner-a", 4, &[REPO])).await;
    assert_eq!(s, 200, "{c_rescue}");
    assert_eq!(
        c_rescue["claimed"][0]["task_id"], p2_r2,
        "after p2_r2's grace elapses, anti-stranding must rescue p2_r2 ahead of p3: {c_rescue}"
    );
}

#[tokio::test]
async fn load_spread_blocks_shared_conflict_key_cross_board_without_blocking_independent_boards() {
    let t = T::new();
    let tok_a = create_device(&t, "runner-a").await;
    let tok_b = create_device(&t, "runner-b").await;
    let repo_only_a = "github.com/example/isolated-a";
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "shared-1", &[REPO], 2).await;
    autopilot_board(&t, "shared-2", &[REPO], 2).await;
    autopilot_board(&t, "isolated", &[repo_only_a], 2).await;
    autopilot_board(&t, "bg-load", &[repo_only_a], 2).await;

    let hb = |units: u32, free: u32, repos: &[&str]| {
        json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": units, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": free,
            "capabilities": [],
            "runners": ["acp", "deterministic", "t3"],
            "repos": repos,
            "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1"]
        })
    };

    // Give runner-a 1 active managed run on bg-load (10/12 = 83.3% vs idle runner-b 8/8 = 100%).
    let bg_task = t.task(WORKER, "bg-load", "Background run on A").await;
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": bg_task,
                "board": "bg-load",
                "kind": "worker",
                "device": "runner-a",
                "runner": "acp",
                "cost_units": 2,
                "state": "running"
            })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 10, &[REPO, repo_only_a])),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8, &[REPO])),
        )
        .await
        .0,
        200
    );

    // Seed stale-grace load_spread hold on `shared-2`'s p3 task (which shares `repo:<REPO>:write`).
    let shared2_p3 = t
        .task_with(
            WORKER,
            json!({ "board": "shared-2", "title": "Shared repo p3", "priority": "p3" }),
        )
        .await;
    let (s, c_seed) = claim_as(
        &t,
        &tok_a,
        default_claim_body("runner-a", 10, &[REPO, repo_only_a]),
    )
    .await;
    assert_eq!(s, 200, "{c_seed}");
    assert!(c_seed["claimed"].as_array().unwrap().is_empty(), "{c_seed}");

    t.advance(TimeDelta::seconds(90));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 10, &[REPO, repo_only_a])),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8, &[REPO])),
        )
        .await
        .0,
        200
    );

    // Add a p2 task on `shared-1` (same REPO -> shares `repo:<REPO>:write`) AND a p3 task on
    // `isolated` (different board + repo exclusive to runner-a).
    let shared1_p2 = t
        .task_with(
            WORKER,
            json!({ "board": "shared-1", "title": "Shared repo p2", "priority": "p2" }),
        )
        .await;
    let isolated_p3 = t
        .task_with(
            WORKER,
            json!({ "board": "isolated", "title": "Isolated repo p3", "priority": "p3" }),
        )
        .await;

    let mut req = default_claim_body("runner-a", 10, &[REPO, repo_only_a]);
    req["max_claims"] = json!(4);
    let (s, c_multi) = claim_as(&t, &tok_a, req).await;
    assert_eq!(s, 200, "{c_multi}");
    let claimed = c_multi["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "runner-a must claim only isolated_p3 and not steal shared repo slot via shared2_p3: {c_multi}"
    );
    assert_eq!(claimed[0]["task_id"], isolated_p3, "{c_multi}");
    assert_ne!(
        claimed[0]["task_id"], shared2_p3,
        "shared2_p3 shares repo:<REPO>:write with yielded shared1_p2"
    );
    let ls_hold = c_multi["holds_summary"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["reason"] == "load_spread")
        .unwrap_or_else(|| panic!("expected load_spread summary for shared1_p2: {c_multi}"));
    assert_eq!(
        ls_hold["count"], 1,
        "load_spread summary must not double-count across rounds: {c_multi}"
    );
    assert!(
        ls_hold["detail"].as_str().unwrap().contains(&shared1_p2),
        "load_spread summary must name shared1_p2: {ls_hold}"
    );

    // runner-b claims shared1_p2 cleanly.
    let (s, c_peer) = claim_as(&t, &tok_b, default_claim_body("runner-b", 8, &[REPO])).await;
    assert_eq!(s, 200, "{c_peer}");
    assert_eq!(c_peer["claimed"][0]["task_id"], shared1_p2, "{c_peer}");
}

#[tokio::test]
async fn load_spread_persists_yielded_scopes_across_multi_round_shrinking_capacity() {
    let t = T::new();
    let tok_a = create_device(&t, "runner-a").await;
    let tok_b = create_device(&t, "runner-b").await;
    let repo_only_a = "github.com/example/isolated-shrink-a";
    t.register(WORKER, Some(REPO), None).await;
    // parallel_tasks = 2 on `alpha`: 1 active slot + 1 free slot.
    autopilot_board(&t, "alpha", &[REPO], 2).await;
    autopilot_board(&t, "isolated", &[repo_only_a], 2).await;
    autopilot_board(&t, "bg-load", &[repo_only_a], 2).await;

    let hb = |units: u32, free: u32, repos: &[&str]| {
        json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": units, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": free,
            "capabilities": [],
            "runners": ["acp", "deterministic", "t3"],
            "repos": repos,
            "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1"]
        })
    };

    // Occupy 1 of 2 parallel_tasks slots on `alpha` with an active run on runner-a
    // (2u of 12u active; runner-a reports 4/12 = 33.3% free, runner-b is idle 8/8 = 100% free).
    let active_alpha = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "Active slot on alpha", "priority": "p2" }),
        )
        .await;
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": active_alpha,
                "board": "alpha",
                "kind": "worker",
                "device": "runner-a",
                "runner": "acp",
                "cost_units": 2,
                "state": "running",
                "conflict_keys": [{ "key": format!("repo:{REPO}:write"), "max": 2 }]
            })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 4, &[REPO, repo_only_a])),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8, &[REPO])),
        )
        .await
        .0,
        200
    );

    // 1. Seed a stale-grace `load_spread` hold on a light (1u) p3 worker on `alpha`.
    let p3_light_stale = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Light p3 stale grace",
                "priority": "p3",
                "resource_units": 1
            }),
        )
        .await;
    let (s, c_seed) = claim_as(
        &t,
        &tok_a,
        default_claim_body("runner-a", 4, &[REPO, repo_only_a]),
    )
    .await;
    assert_eq!(s, 200, "{c_seed}");
    assert!(c_seed["claimed"].as_array().unwrap().is_empty(), "{c_seed}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{p3_light_stale}' AND reason = 'load_spread'"
        )),
        1
    );

    // Advance 90s (> PEER_YIELD_GRACE_MS = 75s) so `p3_light_stale` has elapsed grace.
    t.advance(TimeDelta::seconds(90));
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 4, &[REPO, repo_only_a])),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 8, &[REPO])),
        )
        .await
        .0,
        200
    );

    // 2. Add a heavy (4u) p2 task and a fresh light (1u) p3 task on `alpha`, plus a 2u
    //    independent task on `isolated` (exclusive to runner-a).
    let p2_heavy = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Heavy p2 task",
                "priority": "p2",
                "resource_units": 4
            }),
        )
        .await;
    let p3_light_fresh = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Light p3 fresh",
                "priority": "p3",
                "resource_units": 1
            }),
        )
        .await;
    let isolated_worker = t
        .task_with(
            WORKER,
            json!({
                "board": "isolated",
                "title": "Isolated 2u task",
                "priority": "p3",
                "resource_units": 2
            }),
        )
        .await;

    // 3. Multi-round claim with free_units=4 and max_claims=4:
    //    - Round 0: yields `p2_heavy` (4u) to runner-b, blocks `p3_light_stale` & `p3_light_fresh`,
    //      claims `isolated_worker` (2u), leaving remaining_units=2.
    //    - Round 1: `p2_heavy` (4u > 2u) fails capacity, but `YieldedScopes` from Round 0 MUST
    //      persist so `p3_light_stale` cannot steal alpha's slot and `p3_light_fresh` does not
    //      record a premature `load_spread` hold.
    let mut req = default_claim_body("runner-a", 4, &[REPO, repo_only_a]);
    req["max_claims"] = json!(4);
    let (s, c_worker) = claim_as(&t, &tok_a, req).await;
    assert_eq!(s, 200, "{c_worker}");
    let claimed = c_worker["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "runner-a must claim only isolated_worker and not fall through to p3_light_stale in round 1: {c_worker}"
    );
    assert_eq!(claimed[0]["task_id"], isolated_worker, "{c_worker}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{p2_heavy}' AND reason = 'load_spread'"
        )),
        1,
        "p2_heavy must record its load_spread hold"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{p3_light_fresh}' AND reason = 'load_spread'"
        )),
        0,
        "shadowed p3_light_fresh must not record a premature load_spread hold in round 1"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{p3_light_stale}' AND reason = 'load_spread'"
        )),
        1,
        "shadowed p3_light_stale must keep only its original seeded load_spread hold"
    );

    // runner-b claims `p2_heavy` cleanly in alpha's preserved 2nd parallel_tasks slot.
    let (s, c_peer) = claim_as(&t, &tok_b, default_claim_body("runner-b", 8, &[REPO])).await;
    assert_eq!(s, 200, "{c_peer}");
    assert_eq!(
        c_peer["claimed"][0]["task_id"], p2_heavy,
        "runner-b must receive yielded p2_heavy: {c_peer}"
    );

    // 4. Judge pool variant: Review (2u) yields in round 0, an isolated 2u worker shrinks
    //    remaining_units from 3 -> 1, and Verdict (1u, stale grace) on the same board MUST
    //    remain blocked in round 1 instead of stealing alpha's judge slot.
    let verdict_stale = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Proposal: Pending verdict with stale grace",
                "priority": "p3",
                "auto": false
            }),
        )
        .await;
    let verdict_fresh = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Proposal: Pending verdict fresh",
                "priority": "p3",
                "auto": false
            }),
        )
        .await;
    // Refresh heartbeats so runner-a (3/12 free, active runs > 0) yields to runner-b (4/8 free).
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PUT",
            "/v1/devices/runner-a/heartbeat",
            None,
            Some(hb(12, 3, &[REPO, repo_only_a])),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_b,
            "PUT",
            "/v1/devices/runner-b/heartbeat",
            None,
            Some(hb(8, 4, &[REPO])),
        )
        .await
        .0,
        200
    );
    // Seed a stale `load_spread` hold directly on `verdict_stale` (same board `alpha`, 90s ago).
    let stale_at = (t.state.now() - TimeDelta::seconds(90)).timestamp_millis();
    t.exec(&format!(
        "INSERT INTO scheduler_holds (at, device, board, task_id, reason, detail, policy_version) \
         VALUES ({stale_at}, 'runner-a', 'alpha', '{verdict_stale}', 'load_spread', 'seeded stale verdict yield', 'test')"
    ));

    // Create a review-ready task on `alpha` (generates a 2u `Review` candidate) and a 2u
    // isolated worker on `isolated`.
    let review_task = t
        .task_with(
            WORKER,
            json!({ "board": "alpha", "title": "Ready for review", "priority": "p2" }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &review_task).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{review_task}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "PR: https://github.com/example/repo/pull/943"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &review_task, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    let isolated_worker_2 = t
        .task_with(
            WORKER,
            json!({
                "board": "isolated",
                "title": "Second isolated 2u task",
                "priority": "p3",
                "resource_units": 2
            }),
        )
        .await;

    // Mark WORKER ended AFTER creating all tasks so `touch_agent` does not revive WORKER
    // back to `running` and `is_review_ready` immediately admits Review for `review_task`.
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "ended" })),
    )
    .await;

    let (s, c_judge) = claim_as(
        &t,
        &tok_a,
        json!({
            "device": "runner-a",
            "free_units": 3,
            "runners": ["acp", "deterministic", "t3"],
            "capabilities": [],
            "repos": [REPO, repo_only_a],
            "supported_kinds": ["worker", "review", "verdict"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{c_judge}");
    let judge_claimed = c_judge["claimed"].as_array().unwrap();
    assert_eq!(
        judge_claimed.len(),
        1,
        "runner-a must claim only isolated_worker_2 and not fall through to verdict_stale in round 1: {c_judge}"
    );
    assert_eq!(judge_claimed[0]["task_id"], isolated_worker_2, "{c_judge}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{review_task}' AND reason = 'load_spread'"
        )),
        1,
        "review_task must record its load_spread hold"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{verdict_fresh}' AND reason = 'load_spread'"
        )),
        0,
        "shadowed verdict_fresh must not record a premature load_spread hold in round 1"
    );

    // runner-b claims the yielded `Review` on `alpha` cleanly.
    let (s, c_peer_rev) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "runner-b",
            "free_units": 4,
            "runners": ["acp", "deterministic", "t3"],
            "capabilities": [],
            "repos": [REPO],
            "supported_kinds": ["review", "verdict"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{c_peer_rev}");
    assert_eq!(
        c_peer_rev["claimed"][0]["run"]["kind"], "review",
        "{c_peer_rev}"
    );
    assert_eq!(
        c_peer_rev["claimed"][0]["task_id"], review_task,
        "runner-b must claim yielded Review on alpha: {c_peer_rev}"
    );
}

#[tokio::test]
async fn verdict_hold_skips_unchanged_pending_proposal_until_change_or_blocker_done() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    let judge2 = "t3:judge-two";
    let judge3 = "t3:judge-three";
    t.register(judge2, Some(REPO), None).await;
    t.register(judge3, Some(REPO), None).await;

    // 1. Off-autopilot board with `verdict_judges: true`.
    let (s, v) = t
        .as_user(
            "POST",
            "/v1/boards",
            Some(json!({
                "slug": "manual",
                "title": "Manual",
                "repos": [REPO],
                "autopilot": false,
                "verdict_judges": true,
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let blocker1 = t.task(WORKER, "manual", "Compute counts first").await;
    let prop1 = t
        .task_with(
            WORKER,
            json!({
                "board": "manual",
                "title": "Proposal: Act on counts",
                "body": "Proposal: use counts from blocker1",
                "priority": "p2",
                "auto": false,
                "blockers": [blocker1],
            }),
        )
        .await;
    let prop2 = t
        .task_with(
            WORKER,
            json!({
                "board": "manual",
                "title": "Proposal: Second in batch",
                "body": "Proposal: second pending item in same batch",
                "priority": "p2",
                "auto": false,
            }),
        )
        .await;

    let claim_verdict = || {
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["verdict"],
            "max_claims": 2,
        })
    };

    // Advance past the 90s batch-coalescing debounce window.
    t.advance(TimeDelta::seconds(95));
    let (s, c1) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c1}");
    assert_eq!(c1["claimed"].as_array().unwrap().len(), 1, "{c1}");
    let run1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(c1["claimed"][0]["tasks"], json!([prop1, prop2]));

    // Judge runs, writes a pending note on `prop1` (e.g. acme-101) and NO note on `prop2`,
    // then finishes `succeeded` leaving both pending.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop1}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "No verdict yet; it stays pending while blocker1 is open."
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // Immediately AND past 30m / 2h, neither `prop1` nor `prop2` gets another verdict judge.
    for step_mins in [0, 35, 120] {
        if step_mins > 0 {
            t.advance(TimeDelta::minutes(step_mins));
        }
        let (s, r) = claim_as(&t, &tok, claim_verdict()).await;
        assert_eq!(s, 200, "{r}");
        assert!(
            r["claimed"].as_array().unwrap().is_empty(),
            "unchanged pending proposals must stay held at +{step_mins}m: {r}"
        );
    }

    // Trail Rule: `prop1` keeps the judge's pending note with NO extra dispatcher note;
    // `prop2` (where the judge left no note) gets EXACTLY ONE dispatcher hold note.
    let prop1_detail = t
        .ok("GET", &format!("/v1/tasks/{prop1}"), Some(WORKER), None)
        .await;
    let prop1_notes = prop1_detail["notes"].as_array().unwrap();
    assert_eq!(
        prop1_notes.len(),
        1,
        "prop1 already has judge's pending note; no duplicate note expected: {prop1_notes:?}"
    );
    assert!(
        prop1_notes[0]["text"]
            .as_str()
            .unwrap()
            .contains("No verdict yet"),
        "{prop1_notes:?}"
    );

    let prop2_detail = t
        .ok("GET", &format!("/v1/tasks/{prop2}"), Some(WORKER), None)
        .await;
    let prop2_notes = prop2_detail["notes"].as_array().unwrap();
    assert_eq!(
        prop2_notes.len(),
        1,
        "prop2 must receive exactly one dispatcher hold note across repeated polls: {prop2_notes:?}"
    );
    assert!(
        prop2_notes[0]["text"].as_str().unwrap().contains(&run1),
        "dispatcher hold note must name run id {run1}: {prop2_notes:?}"
    );

    // Pure rank update on `prop1` must NOT wake it.
    assert_eq!(
        t.patch(WORKER, &prop1, json!({ "rank": 1 }))
            .await
            .0
            .as_u16(),
        200
    );
    let (s, r_rank) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r_rank}");
    assert!(
        r_rank["claimed"].as_array().unwrap().is_empty(),
        "rank-only update must not wake held proposal: {r_rank}"
    );

    // 2. A brand-new sibling proposal on the same board/parent dispatches WITHOUT the held ones,
    //    and a cancelled/failed verdict run does NOT hold it.
    let prop3 = t
        .task_with(
            WORKER,
            json!({
                "board": "manual",
                "title": "Proposal: Fresh sibling",
                "body": "Proposal: fresh item",
                "priority": "p1",
                "auto": false,
            }),
        )
        .await;
    let (s, c_sib) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c_sib}");
    assert_eq!(c_sib["claimed"][0]["tasks"], json!([prop3]));
    let run_sib = c_sib["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_sib}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    let (s, c_sib_retry) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c_sib_retry}");
    assert_eq!(
        c_sib_retry["claimed"][0]["tasks"],
        json!([prop3]),
        "cancelled verdict run must be retried immediately: {c_sib_retry}"
    );
    let run_sib2 = c_sib_retry["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_sib2}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        t.patch(
            WORKER,
            &prop3,
            json!({ "status": "dropped", "reason": "cleanup sibling" })
        )
        .await
        .0
        .as_u16(),
        200
    );

    // 3. Finishing `blocker1` (`task_done`) wakes `prop1` (and leaves `prop2` held).
    assert_eq!(t.claim(WORKER, &blocker1).await.0, 200);
    assert_eq!(t.done(WORKER, &blocker1, check(0)).await.0.as_u16(), 200);
    let (s, c_unblocked) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c_unblocked}");
    assert_eq!(
        c_unblocked["claimed"][0]["tasks"],
        json!([prop1]),
        "done blocker must wake prop1 while prop2 stays held: {c_unblocked}"
    );
    let run_u = c_unblocked["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_u}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop1}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "verdict: pending — still waiting on follow-up note"
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_u}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, r_reheld) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{r_reheld}");
    assert!(r_reheld["claimed"].as_array().unwrap().is_empty());

    // 4. Adding a note on `prop1` wakes `prop1`.
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop1}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Added updated benchmark counts."
        })),
    )
    .await;
    let (s, c_note) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c_note}");
    assert_eq!(c_note["claimed"][0]["tasks"], json!([prop1]));
    let run_n = c_note["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{run_n}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }

    // 5. Updating body wakes `prop1`, and updating blockers wakes `prop2`.
    assert_eq!(
        t.patch(
            WORKER,
            &prop1,
            json!({ "body": "Proposal: updated body with counts" })
        )
        .await
        .0
        .as_u16(),
        200
    );
    let (s, c_body) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c_body}");
    assert_eq!(c_body["claimed"][0]["tasks"], json!([prop1]));
    let run_b = c_body["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{run_b}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }

    assert_eq!(
        t.patch(WORKER, &prop2, json!({ "blockers": [blocker1] }))
            .await
            .0
            .as_u16(),
        200
    );
    let (s, c_blk) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c_blk}");
    assert_eq!(c_blk["claimed"][0]["tasks"], json!([prop2]));
    let run_blk = c_blk["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for st in ["running", "succeeded"] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{run_blk}"),
                None,
                Some(json!({ "state": st })),
            )
            .await
            .0,
            200
        );
    }

    // Clean up `prop1` and `prop2` before testing two-judge / tie-breaker flow.
    for id in [&prop1, &prop2] {
        assert_eq!(
            t.patch(
                WORKER,
                id,
                json!({ "status": "dropped", "reason": "done testing hold" })
            )
            .await
            .0
            .as_u16(),
            200
        );
    }

    // 6. Two-judge handoff (`verdict: accept` leaving pending) -> 2nd judge runs;
    //    disagreement (`verdict: decline`) -> 3rd tie-breaker runs; 3rd leaving pending -> held.
    let big_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "manual",
                "title": "Proposal: Large security change",
                "body": "Proposal: two-judge flow",
                "priority": "p1",
                "size": "l",
                "auto": false,
            }),
        )
        .await;
    // Judge 1 accepts (1/2) and leaves pending.
    let (s, cj1) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{cj1}");
    let rj1 = cj1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rj1}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{big_prop}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "verdict: accept (1/2) — size L, waiting for second independent judge"
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rj1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 2nd judge dispatches immediately; judge2 disagrees -> 3rd judge dispatches.
    let (s, cj2) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{cj2}");
    assert_eq!(
        cj2["claimed"][0]["tasks"],
        json!([big_prop]),
        "first judge's `verdict: accept` must allow 2nd independent judge: {cj2}"
    );
    let rj2 = cj2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rj2}"),
            None,
            Some(json!({ "state": "running", "agent_id": judge2 })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{big_prop}/notes"),
        Some(judge2),
        Some(json!({
            "agent": judge2,
            "kind": "decision",
            "text": "verdict: decline — disagree on scope"
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rj2}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 3rd tie-breaking judge dispatches; if it leaves pending, further runs are held.
    let (s, cj3) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{cj3}");
    assert_eq!(
        cj3["claimed"][0]["tasks"],
        json!([big_prop]),
        "1-vs-1 disagreement must allow 3rd tie-breaking judge: {cj3}"
    );
    let rj3 = cj3["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rj3}"),
            None,
            Some(json!({ "state": "running", "agent_id": judge3 })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{big_prop}/notes"),
        Some(judge3),
        Some(json!({
            "agent": judge3,
            "kind": "decision",
            "text": "verdict: accept — still forgot to flip auto"
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rj3}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, cj4) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{cj4}");
    assert!(
        cj4["claimed"].as_array().unwrap().is_empty(),
        "must not spin a 4th judge after 3rd judge leaves proposal pending: {cj4}"
    );

    // 7. Fast-lane P1 proposal on an autopilot project board with curate enabled:
    //    held unchanged proposal neither re-dispatches Verdict nor blocks Goal review.
    autopilot_board(&t, "fast", &[REPO], 1).await;
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/boards/fast",
            Some(json!({ "goal": "Keep verdict loop quiet", "curate_every_secs": 86_400 })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    let done_task = t.task(WORKER, "fast", "Shipped item").await;
    assert_eq!(t.claim(WORKER, &done_task).await.0, 200);
    assert_eq!(t.done(WORKER, &done_task, check(0)).await.0.as_u16(), 200);
    let fast_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "fast",
                "title": "Proposal: Fast-lane P1",
                "body": "Proposal: fast-lane p1 waiting on blocker",
                "priority": "p1",
                "auto": false,
            }),
        )
        .await;
    let (s, cf1) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{cf1}");
    assert_eq!(cf1["claimed"][0]["tasks"], json!([fast_prop]));
    let rf1 = cf1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rf1}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{fast_prop}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "No verdict yet; waiting on external evidence."
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rf1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::hours(2));
    let (s, cf_hold) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["verdict", "goal"],
            "max_claims": 2,
        }),
    )
    .await;
    assert_eq!(s, 200, "{cf_hold}");
    let claimed = cf_hold["claimed"].as_array().unwrap();
    assert_eq!(claimed.len(), 1, "{cf_hold}");
    assert_eq!(
        claimed[0]["run"]["kind"], "goal",
        "held fast-lane proposal must neither re-dispatch verdict nor starve goal review: {cf_hold}"
    );
}

#[tokio::test]
async fn verdict_auto_false_proposal_accept_and_judge_edits_stop_redispatch_loop() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    let judge2 = "claude:judge-2";
    let judge3 = "claude:judge-3";
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(judge2, Some(REPO), None).await;
    t.register(judge3, Some(REPO), None).await;

    let (s, v) = t
        .as_user(
            "POST",
            "/v1/boards",
            Some(json!({
                "slug": "manual",
                "title": "Manual",
                "repos": [REPO],
                "autopilot": false,
                "verdict_judges": true,
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let claim_verdict = || {
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["verdict"],
            "max_claims": 1,
        })
    };

    // 1. User-owned (`auto=false`) proposal accepted by Judge 1 with `verdict: accept` +
    //    `proposal: false` (keeping `auto: false`) immediately leaves the verdict queue with
    //    zero re-dispatches.
    let user_owned_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "manual",
                "title": "Proposal: Register custom domain (user-owned)",
                "body": "Proposal: founder action required.",
                "priority": "p1",
                "auto": false,
            }),
        )
        .await;
    let (s, c1) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c1}");
    assert_eq!(c1["claimed"][0]["tasks"], json!([user_owned_prop]));
    let r1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{user_owned_prop}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "verdict: accept — valid user-owned p1, keeping auto=false"
        })),
    )
    .await;
    let (s, cleared) = t
        .patch(
            REVIEWER,
            &user_owned_prop,
            json!({ "proposal": false, "body": "Founder action required." }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{cleared}");
    assert_eq!(cleared["is_proposal"], json!(false));
    assert_eq!(cleared["proposal"], json!(false));
    assert_eq!(cleared["auto"], json!(false));
    assert_eq!(cleared["ready"], json!(true));
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, c_after_clear) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c_after_clear}");
    assert!(
        c_after_clear["claimed"].as_array().unwrap().is_empty(),
        "clearing proposal=false after verdict: accept must stop verdict re-dispatch: {c_after_clear}"
    );

    // 2. Regression for verdict-cycle floor self-erasure: when Judge 1 writes `verdict: accept`
    //    AND edits the task (e.g. strips `Proposal:` from body or tightens acceptance) during
    //    Run 1 while leaving `proposal=true, auto=false`, Judge 2 runs once; if Judge 2 also
    //    writes `verdict: accept` and edits the task without clearing `proposal=false`, the
    //    dispatcher MUST preserve Judge 1's vote and hold instead of looping forever.
    let edited_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "manual",
                "title": "Proposal: Founder GTM checklist",
                "body": "Proposal: founder GTM sprint.",
                "priority": "p1",
                "auto": false,
            }),
        )
        .await;
    let (s, e1) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{e1}");
    assert_eq!(e1["claimed"][0]["tasks"], json!([edited_prop]));
    let er1 = e1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{er1}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{edited_prop}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "verdict: accept — keeping auto=false and tightening body"
        })),
    )
    .await;
    // Judge 1 edits body AFTER writing the verdict note (inside Run 1) without clearing proposal.
    assert_eq!(
        t.patch(
            REVIEWER,
            &edited_prop,
            json!({ "body": "Founder GTM sprint (body cleaned by judge 1)." }),
        )
        .await
        .0
        .as_u16(),
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{er1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // Judge 2 dispatches (1 vote so far -> two-judge handoff).
    let (s, e2) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{e2}");
    assert_eq!(e2["claimed"][0]["tasks"], json!([edited_prop]));
    let er2 = e2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{er2}"),
            None,
            Some(json!({ "state": "running", "agent_id": judge2 })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{edited_prop}/notes"),
        Some(judge2),
        Some(json!({
            "agent": judge2,
            "kind": "decision",
            "text": "verdict: accept — concur, still forgot --proposal=false"
        })),
    )
    .await;
    // Judge 2 also edits acceptance inside Run 2.
    assert_eq!(
        t.patch(
            judge2,
            &edited_prop,
            json!({ "acceptance": "Founder GTM sprint checklist completed." }),
        )
        .await
        .0
        .as_u16(),
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{er2}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // With both Judge 1 and Judge 2 counted (2 accepts), Judge 3 MUST NOT dispatch.
    let (s, e3) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{e3}");
    assert!(
        e3["claimed"].as_array().unwrap().is_empty(),
        "judge 1's own task_updated must not erase its vote and spin an infinite loop: {e3}"
    );

    // 3. An external edit by the proposer AFTER Run 2 ended still wakes a new verdict cycle.
    assert_eq!(
        t.patch(
            WORKER,
            &edited_prop,
            json!({ "body": "Founder GTM sprint revised with new milestones." }),
        )
        .await
        .0
        .as_u16(),
        200
    );
    let (s, e_wake) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{e_wake}");
    assert_eq!(
        e_wake["claimed"][0]["tasks"],
        json!([edited_prop]),
        "external proposer edit after verdict hold must wake a new verdict cycle: {e_wake}"
    );
    let er3 = e_wake["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{er3}"),
            None,
            Some(json!({ "state": "running", "agent_id": judge3 })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{edited_prop}/notes"),
        Some(judge3),
        Some(json!({
            "agent": judge3,
            "kind": "decision",
            "text": "verdict: accept (1/2) — revised scope looks good"
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{er3}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    // Because the external edit started a fresh cycle, Judge 3's single vote allows a 2nd judge.
    let (s, e_cycle2) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{e_cycle2}");
    assert_eq!(
        e_cycle2["claimed"][0]["tasks"],
        json!([edited_prop]),
        "new cycle after external edit must reset prior-cycle votes: {e_cycle2}"
    );
}

#[tokio::test]
async fn verdict_hold_post_terminal_run_patch_does_not_swallow_waking_changes() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;

    let (s, v) = t
        .as_user(
            "POST",
            "/v1/boards",
            Some(json!({
                "slug": "manual",
                "title": "Manual",
                "repos": [REPO],
                "autopilot": false,
                "verdict_judges": true,
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let blocker = t.task(WORKER, "manual", "Compute counts first").await;
    let prop = t
        .task_with(
            WORKER,
            json!({
                "board": "manual",
                "title": "Proposal: Act on counts",
                "body": "Proposal: wait for counts",
                "priority": "p2",
                "auto": false,
                "blockers": [blocker],
            }),
        )
        .await;

    let claim_verdict = || {
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["verdict"],
            "max_claims": 2,
        })
    };

    t.advance(TimeDelta::seconds(95));
    let (s, c1) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c1}");
    let run1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "No verdict yet; waiting on blocker."
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 1. A waking note arrives AFTER `run1` succeeded, followed by an async post-terminal
    //    `transcript_uri`/`transcript_sha256` PATCH on `run1`. The post-terminal PATCH must
    //    NOT advance `end_seq` past the waking note.
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Added new evidence after run1 succeeded."
        })),
    )
    .await;
    let (ps, pv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run1}"),
        None,
        Some(json!({
            "transcript_uri": "s3://bucket/run1.jsonl",
            "transcript_sha256": "deadbeef0123456789"
        })),
    )
    .await;
    assert_eq!(ps, 200, "{pv}");

    let (s, c2) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c2}");
    assert_eq!(
        c2["claimed"][0]["tasks"],
        json!([prop]),
        "post-terminal transcript_uri PATCH must not swallow intervening waking note: {c2}"
    );
    let run2 = c2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 2. Same check for a blocker finishing (`task_done`) followed by a post-terminal
    //    `transcript_uri` PATCH (and with the judge leaving no note during `run2`, then
    //    a note from the same agent after `succeeded` must NOT be misclassified as in-run).
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    assert_eq!(t.claim(WORKER, &blocker).await.0, 200);
    assert_eq!(t.done(WORKER, &blocker, check(0)).await.0.as_u16(), 200);
    let (ps, pv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run2}"),
        None,
        Some(json!({
            "transcript_uri": "s3://bucket/run2.jsonl",
            "transcript_sha256": "0123456789abcdef"
        })),
    )
    .await;
    assert_eq!(ps, 200, "{pv}");

    let (s, c3) = claim_as(&t, &tok, claim_verdict()).await;
    assert_eq!(s, 200, "{c3}");
    assert_eq!(
        c3["claimed"][0]["tasks"],
        json!([prop]),
        "post-terminal transcript_uri PATCH must not swallow intervening blocker task_done: {c3}"
    );
}

#[tokio::test]
async fn revalidate_verdict_rejects_stale_candidate_after_concurrent_batched_verdict_run() {
    use board_proto::{DispatchClaimRequest, RunKind};

    let t = T::new();
    let tok_a = create_device(&t, "runner-a").await;
    create_device(&t, "runner-b").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;

    let (s, v) = t
        .as_user(
            "POST",
            "/v1/boards",
            Some(json!({
                "slug": "manual",
                "title": "Manual",
                "repos": [REPO],
                "autopilot": false,
                "verdict_judges": true,
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // Start with `prop2` alone so `runner-b`'s `prepare_claim` produces a verdict candidate
    // covering `[prop2]`.
    let prop2 = t
        .task_with(
            WORKER,
            json!({
                "board": "manual",
                "title": "Proposal: Secondary batch item",
                "body": "Proposal: p2 item",
                "priority": "p2",
                "auto": false,
            }),
        )
        .await;
    t.advance(TimeDelta::seconds(95));

    let req_b = crate::ops::dispatch::validate_claim(DispatchClaimRequest {
        device: "runner-b".parse().unwrap(),
        free_units: 8,
        memory: None,
        runners: vec![
            "acp".to_owned(),
            "t3".to_owned(),
            "deterministic".to_owned(),
        ],
        capabilities: Vec::new(),
        repos: vec![REPO.to_owned()],
        supported_kinds: vec![RunKind::Verdict],
        quota_bucket: None,
        max_claims: Some(1),
    })
    .unwrap();
    let db = t.state.db();
    let prep_b = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, req_b)
        })
        .unwrap();

    // Between `runner-b`'s `prepare_claim` and `commit_claim`, a higher-priority `prop1`
    // appears and `runner-a` claims and completes a batched verdict run `[prop1, prop2]`
    // whose `runs.task_id` / `events.task` is `prop1` (so `prop2` is non-primary).
    let prop1 = t
        .task_with(
            WORKER,
            json!({
                "board": "manual",
                "title": "Proposal: Primary batch item",
                "body": "Proposal: p1 item",
                "priority": "p1",
                "auto": false,
            }),
        )
        .await;
    t.advance(TimeDelta::seconds(95));
    let (s, c_a) = claim_as(
        &t,
        &tok_a,
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp", "t3", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["verdict"],
            "max_claims": 1,
        }),
    )
    .await;
    assert_eq!(s, 200, "{c_a}");
    assert_eq!(c_a["claimed"][0]["tasks"], json!([prop1, prop2]));
    assert_eq!(c_a["claimed"][0]["run"]["task_id"], json!(prop1));
    let run_a = c_a["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run_a}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop2}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "No verdict yet; waiting on external evidence."
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run_a}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // `runner-b` now commits its stale `PreparedClaim` for `[prop2]`. Because `run_a`
    // created/updated a verdict run on the same board since `prep_b`'s snapshot (even though
    // `run_a`'s `events.task` was `prop1`, not `prop2`), revalidation must reject the stale
    // candidate instead of double-dispatching `prop2`.
    let res_b = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-b", prep_b),
        )
        .unwrap();
    assert!(
        res_b.claimed.is_empty(),
        "stale verdict candidate for non-primary batched task {prop2} must be rejected: {res_b:?}"
    );
}

#[tokio::test]
async fn worker_rework_boost_prioritizes_reopened_draft_prs_within_priority_band() {
    let t = T::new();
    let tok = create_device(&t, "mac-rework").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(DISPATCH_MAC, Some(REPO), None).await;
    autopilot_board(&t, "rw", &[REPO], 4).await;

    // 1. Create a fresh P1 unranked task and several P2 tasks covering all rework triggers
    //    plus negative controls (fresh PR mention, spoofed non-dispatcher review: void, and
    //    pre-start failed worker run with an earlier PR mention).
    let fresh_p1 = t
        .task_with(
            WORKER,
            json!({ "board": "rw", "title": "Fresh P1 unranked", "priority": "p1", "size": "l" }),
        )
        .await;
    let fresh_p2_r1 = t
        .task_with(
            WORKER,
            json!({ "board": "rw", "title": "Fresh P2 rank 1", "priority": "p2", "rank": 1 }),
        )
        .await;
    let fresh_mentions_pr_r2 = t
        .task_with(
            WORKER,
            json!({ "board": "rw", "title": "Fresh P2 mentioning old PR", "priority": "p2", "rank": 2 }),
        )
        .await;
    let spoofed_void_r3 = t
        .task_with(
            WORKER,
            json!({ "board": "rw", "title": "Fresh P2 with spoofed void", "priority": "p2", "rank": 3 }),
        )
        .await;
    let prestart_fail_r4 = t
        .task_with(
            WORKER,
            json!({ "board": "rw", "title": "Fresh P2 pre-start spawn fail", "priority": "p2", "rank": 4 }),
        )
        .await;
    let void_conflict_r10 = t
        .task_with(
            WORKER,
            json!({ "board": "rw", "title": "Reopened via dispatcher void", "priority": "p2", "rank": 10 }),
        )
        .await;
    let review_fail_r14 = t
        .task_with(
            WORKER,
            json!({ "board": "rw", "title": "Reopened via review fail", "priority": "p2", "rank": 14 }),
        )
        .await;
    let conflict_rework_unranked = t
        .task_with(
            WORKER,
            json!({ "board": "rw", "title": "Unranked conflict rework", "priority": "p2", "size": "l" }),
        )
        .await;
    let prior_worker_pr_unranked = t
        .task_with(
            WORKER,
            json!({ "board": "rw", "title": "Unranked prior worker + PR", "priority": "p2", "size": "l" }),
        )
        .await;

    // Negative control A: fresh task whose note mentions an unrelated PR URL (never worked).
    t.ok(
        "POST",
        &format!("/v1/tasks/{fresh_mentions_pr_r2}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "verdict: accept (follow-up to https://github.com/example/repo/pull/1)"
        })),
    )
    .await;

    // Negative control B: non-dispatcher `review: void` must NOT grant rework boost.
    t.ok(
        "POST",
        &format!("/v1/tasks/{spoofed_void_r3}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "decision",
            "text": "review: void. Unauthorized."
        })),
    )
    .await;

    // Negative control C: proposal note mentions an old PR, then a managed worker run fails
    // before starting (`started_at IS NULL`) and its spawn backoff expires -> still NOT rework.
    t.ok(
        "POST",
        &format!("/v1/tasks/{prestart_fail_r4}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "note",
            "text": "Related historical PR https://github.com/example/repo/pull/2"
        })),
    )
    .await;
    t.advance(TimeDelta::minutes(1));
    let (s, pre_run) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "device": "mac-rework",
            "board": "rw",
            "task_id": prestart_fail_r4,
            "kind": "worker",
            "runner": "acp",
            "title": "pre-start fail test"
        })),
    )
    .await;
    assert_eq!(s, 200, "{pre_run}");
    let pre_run_id = pre_run["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{pre_run_id}"),
            None,
            Some(json!({ "state": "failed" })),
        )
        .await
        .0,
        200
    );
    // Advance past fast spawn-failure backoff window (30s) so `prestart_fail_r4` is eligible.
    t.advance(TimeDelta::minutes(10));

    // Rework trigger 1: LLM review judge `review: fail` decision note (rank 14).
    t.ok(
        "POST",
        &format!("/v1/tasks/{review_fail_r14}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "review: fail. Address missing edge-case test on PR #387."
        })),
    )
    .await;

    // Rework trigger 2: deterministic pre-review `decision: review: fail (conflict rework)`.
    t.ok(
        "POST",
        &format!("/v1/tasks/{conflict_rework_unranked}/notes"),
        Some(DISPATCH_MAC),
        Some(json!({
            "agent": DISPATCH_MAC,
            "kind": "decision",
            "text": "decision: review: fail (conflict rework). Skipped LLM review judge: pull request https://github.com/example/repo/pull/404 reports CONFLICTING/DIRTY merge state."
        })),
    )
    .await;

    // Rework trigger 3: deterministic post-pass `decision: review: void` from dispatcher.
    t.ok(
        "POST",
        &format!("/v1/tasks/{void_conflict_r10}/notes"),
        Some(DISPATCH_MAC),
        Some(json!({
            "agent": DISPATCH_MAC,
            "kind": "decision",
            "text": "decision: review: void. The dispatcher set this task open for a new worker: PR conflicts with main."
        })),
    )
    .await;

    // Rework trigger 4: prior worker claim + PR URL note posted during/after work, then released.
    assert!(
        t.claim(WORKER, &prior_worker_pr_unranked)
            .await
            .0
            .is_success()
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{prior_worker_pr_unranked}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Opened draft PR https://github.com/example/repo/pull/501 before pausing."
        })),
    )
    .await;
    assert_eq!(
        t.patch(
            WORKER,
            &prior_worker_pr_unranked,
            json!({ "status": "open" })
        )
        .await
        .0
        .as_u16(),
        200
    );

    // Round 1: claim top 4 workers.
    // Expected strict order:
    //   1. `fresh_p1` (P1 always beats P2 rework — bounded within priority band!)
    //   2. `void_conflict_r10` (P2 rework rank 10)
    //   3. `review_fail_r14` (P2 rework rank 14)
    //   4. `conflict_rework_unranked` (P2 rework unranked — beats `fresh_p2_r1`!)
    let (s, r1) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-rework",
            "free_units": 16,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{r1}");
    let claimed1 = r1["claimed"].as_array().unwrap();
    let ids1: Vec<&str> = claimed1
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids1,
        [
            fresh_p1.as_str(),
            void_conflict_r10.as_str(),
            review_fail_r14.as_str(),
            conflict_rework_unranked.as_str(),
        ],
        "expected P1 fresh > P2 rework rank 10 > P2 rework rank 14 > P2 rework unranked: {r1}"
    );
    assert!(
        claimed1[0]["score_breakdown"]["rank"].as_f64().unwrap() < 2_450.0,
        "fresh P1 must not get rework boost: {}",
        claimed1[0]["score_breakdown"]
    );
    for (idx, claim) in claimed1.iter().enumerate().skip(1) {
        assert!(
            claim["score_breakdown"]["rank"].as_f64().unwrap() >= 2_450.0,
            "rework claim #{idx} must include WORKER_REWORK_BOOST: {}",
            claim["score_breakdown"]
        );
    }

    // Verify Trail Rule `run_created` event carries `"rework": true` for rework runs only.
    let events = t.ok("GET", "/v1/events?limit=200", None, None).await;
    let run_events = events["events"].as_array().unwrap();
    let fresh_p1_run_id = claimed1[0]["run"]["id"].as_str().unwrap();
    let rework_run_id = claimed1[2]["run"]["id"].as_str().unwrap();
    let fresh_evt = run_events
        .iter()
        .find(|e| e["type"] == "run_created" && e["payload"]["run_id"] == fresh_p1_run_id)
        .unwrap();
    let rework_evt = run_events
        .iter()
        .find(|e| e["type"] == "run_created" && e["payload"]["run_id"] == rework_run_id)
        .unwrap();
    assert!(fresh_evt["payload"].get("rework").is_none());
    assert_eq!(rework_evt["payload"]["rework"], true);

    // Close the first 4 claimed tasks so we can inspect the exact remaining queue order:
    // `prior_worker_pr_unranked` (rework!) MUST beat `fresh_p2_r1`, and all three negative
    // controls (`rank 2, 3, 4`) MUST stay behind `fresh_p2_r1` without any rework boost.
    for c in claimed1 {
        let rid = c["run"]["id"].as_str().unwrap();
        let tid = c["task_id"].as_str().unwrap();
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{rid}"),
                None,
                Some(json!({ "state": "cancelled" })),
            )
            .await
            .0,
            200
        );
        assert_eq!(
            t.patch(
                WORKER,
                tid,
                json!({ "status": "dropped", "reason": "test cleanup" }),
            )
            .await
            .0
            .as_u16(),
            200
        );
    }

    let (s, r2) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-rework",
            "free_units": 16,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{r2}");
    let claimed2 = r2["claimed"].as_array().unwrap();
    let ids2: Vec<&str> = claimed2
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids2,
        [
            prior_worker_pr_unranked.as_str(),
            fresh_p2_r1.as_str(),
            fresh_mentions_pr_r2.as_str(),
            spoofed_void_r3.as_str(),
        ],
        "prior worker + PR must beat fresh rank 1, while negative controls keep fresh rank order: {r2}"
    );
    assert!(
        claimed2[0]["score_breakdown"]["rank"].as_f64().unwrap() >= 2_450.0,
        "prior worker + PR must get WORKER_REWORK_BOOST: {}",
        claimed2[0]["score_breakdown"]
    );
    for (idx, claim) in claimed2.iter().enumerate().skip(1) {
        assert!(
            claim["score_breakdown"]["rank"].as_f64().unwrap() <= 2_400.0,
            "fresh/negative claim #{idx} must NOT get rework boost: {}",
            claim["score_breakdown"]
        );
    }

    // Verify `prestart_fail_r4` also has no rework boost.
    for c in claimed2 {
        let rid = c["run"]["id"].as_str().unwrap();
        let tid = c["task_id"].as_str().unwrap();
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{rid}"),
                None,
                Some(json!({ "state": "cancelled" })),
            )
            .await
            .0,
            200
        );
        assert_eq!(
            t.patch(
                WORKER,
                tid,
                json!({ "status": "dropped", "reason": "test cleanup" }),
            )
            .await
            .0
            .as_u16(),
            200
        );
    }
    let (s, r3) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-rework",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{r3}");
    let c3 = &r3["claimed"][0];
    assert_eq!(c3["task_id"], prestart_fail_r4);
    assert!(
        c3["score_breakdown"]["rank"].as_f64().unwrap() <= 2_100.0,
        "pre-start spawn failure with old PR note must NOT get rework boost: {}",
        c3["score_breakdown"]
    );
}

#[tokio::test]
async fn worker_rework_boost_never_inverts_expedited_bands() {
    let t = T::new();
    let tok = create_device(&t, "mac-rw-exp").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "rwexp", &[REPO], 4).await;

    let normal_p1_rework = t
        .task_with(
            WORKER,
            json!({ "board": "rwexp", "title": "Normal P1 rework rank 1", "priority": "p1", "rank": 1 }),
        )
        .await;
    let exp_p3_fresh = t
        .task_with(
            WORKER,
            json!({ "board": "rwexp", "title": "Expedited P3 fresh", "priority": "p3", "size": "l" }),
        )
        .await;
    let exp_p2_fresh_r1 = t
        .task_with(
            WORKER,
            json!({ "board": "rwexp", "title": "Expedited P2 fresh rank 1", "priority": "p2", "rank": 1 }),
        )
        .await;
    let exp_p2_rework_unranked = t
        .task_with(
            WORKER,
            json!({ "board": "rwexp", "title": "Expedited P2 rework unranked", "priority": "p2", "size": "l" }),
        )
        .await;
    let exp_p1_fresh = t
        .task_with(
            WORKER,
            json!({ "board": "rwexp", "title": "Expedited P1 fresh", "priority": "p1", "size": "l" }),
        )
        .await;

    for tid in [
        &exp_p3_fresh,
        &exp_p2_fresh_r1,
        &exp_p2_rework_unranked,
        &exp_p1_fresh,
    ] {
        let ver = t.get_task(tid).await["version"].as_i64().unwrap();
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/tasks/{tid}"),
                Some(json!({ "version": ver, "expedited": true })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{v}");
    }

    for tid in [&normal_p1_rework, &exp_p2_rework_unranked] {
        t.ok(
            "POST",
            &format!("/v1/tasks/{tid}/notes"),
            Some(REVIEWER),
            Some(json!({
                "agent": REVIEWER,
                "kind": "decision",
                "text": "review: fail. Rework required."
            })),
        )
        .await;
    }

    // Claim top 4:
    //   1. `exp_p1_fresh` (expedited P1 > expedited P2 rework)
    //   2. `exp_p2_rework_unranked` (expedited P2 rework > expedited P2 fresh rank 1)
    //   3. `exp_p2_fresh_r1` (expedited P2 fresh > expedited P3 fresh)
    //   4. `exp_p3_fresh` (expedited P3 fresh > normal P1 rework rank 1!)
    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-rw-exp",
            "free_units": 16,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let ids: Vec<&str> = r["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        [
            exp_p1_fresh.as_str(),
            exp_p2_rework_unranked.as_str(),
            exp_p2_fresh_r1.as_str(),
            exp_p3_fresh.as_str(),
        ],
        "rework boost must stay strictly inside expedited and priority bands: {r}"
    );
    assert!(!ids.contains(&normal_p1_rework.as_str()));
}

#[tokio::test]
async fn worker_rework_boost_requires_pr_for_prior_started_worker_run() {
    let t = T::new();
    let tok = create_device(&t, "mac-rw-run").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "rwrun", &[REPO], 3).await;

    let fresh_r1 = t
        .task_with(
            WORKER,
            json!({ "board": "rwrun", "title": "Fresh rank 1", "priority": "p2", "rank": 1 }),
        )
        .await;
    let started_no_pr = t
        .task_with(
            WORKER,
            json!({ "board": "rwrun", "title": "Prior run without PR", "priority": "p2", "rank": 5 }),
        )
        .await;
    let started_with_pr = t
        .task_with(
            WORKER,
            json!({ "board": "rwrun", "title": "Prior run with PR", "priority": "p2", "size": "l" }),
        )
        .await;

    // Both `started_no_pr` and `started_with_pr` have a started managed worker run (`leased ->
    // running -> failed`, without `task_claimed`), but only `started_with_pr` posted a PR URL.
    for (tid, post_pr) in [(&started_no_pr, false), (&started_with_pr, true)] {
        let (s, run) = send_as(
            &t,
            &tok,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "device": "mac-rw-run",
                "board": "rwrun",
                "task_id": tid,
                "kind": "worker",
                "runner": "acp",
                "title": "prior worker run"
            })),
        )
        .await;
        assert_eq!(s, 200, "{run}");
        let rid = run["id"].as_str().unwrap().to_owned();
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{rid}"),
                None,
                Some(json!({ "state": "running", "agent_id": WORKER })),
            )
            .await
            .0,
            200
        );
        if post_pr {
            t.ok(
                "POST",
                &format!("/v1/tasks/{tid}/notes"),
                Some(WORKER),
                Some(json!({
                    "agent": WORKER,
                    "kind": "note",
                    "text": "Opened draft PR https://github.com/example/repo/pull/777"
                })),
            )
            .await;
        }
        // Advance past fast-spawn-fail threshold (30s) before failing so no spawn backoff applies.
        t.advance(TimeDelta::minutes(2));
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{rid}"),
                None,
                Some(json!({ "state": "failed" })),
            )
            .await
            .0,
            200
        );
    }

    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-rw-run",
            "free_units": 12,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 3
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let claimed = r["claimed"].as_array().unwrap();
    let ids: Vec<&str> = claimed
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    // `started_with_pr` (unranked rework) beats `fresh_r1`, while `started_no_pr` (rank 5, no PR)
    // stays behind `fresh_r1` without any rework boost.
    assert_eq!(
        ids,
        [
            started_with_pr.as_str(),
            fresh_r1.as_str(),
            started_no_pr.as_str(),
        ],
        "{r}"
    );
    assert!(claimed[0]["score_breakdown"]["rank"].as_f64().unwrap() >= 2_450.0);
    assert!(claimed[1]["score_breakdown"]["rank"].as_f64().unwrap() <= 2_400.0);
    assert!(claimed[2]["score_breakdown"]["rank"].as_f64().unwrap() <= 2_000.0);
}

#[tokio::test]
async fn prior_lease_globs_exclude_explicitly_released_speculative_leases() {
    let t = T::new();
    let tok = create_device(&t, "mac-prior-rel").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register("t3:peer-proto", Some(REPO), None).await;
    autopilot_board(&t, "prel", &[REPO], 4).await;

    // Task body names no paths; prior leases are the sole source of `likely_paths`.
    let target = t
        .task_with(
            WORKER,
            json!({
                "board": "prel",
                "title": "Narrow prior leases after explicit release",
                "body": "Fix scheduler behavior",
                "priority": "p2"
            }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &target).await.0, 200);
    let leased = t
        .ok(
            "POST",
            "/v1/leases",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "task": target,
                "repo": REPO,
                "globs": [
                    "crates/board-proto/src/lib.rs",
                    "crates/board-server/src/ops/dispatch.rs"
                ]
            })),
        )
        .await;
    let proto_lease_id = leased["leases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["glob"] == "crates/board-proto/src/lib.rs")
        .unwrap()["id"]
        .as_i64()
        .unwrap();

    // Worker explicitly releases the speculative `board-proto` lease before reopening `target`.
    t.ok(
        "DELETE",
        &format!("/v1/leases/{proto_lease_id}"),
        Some(WORKER),
        None,
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &target, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    // An unrelated doing task holds `crates/board-proto/src/lib.rs`.
    let peer_proto = t.task("t3:peer-proto", "prel", "Peer proto change").await;
    assert_eq!(t.claim("t3:peer-proto", &peer_proto).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:peer-proto"),
        Some(json!({
            "agent": "t3:peer-proto",
            "task": peer_proto,
            "repo": REPO,
            "globs": ["crates/board-proto/src/lib.rs"]
        })),
    )
    .await;

    // Positive control first: if an active doing task holds `ops/dispatch.rs` (which was NOT
    // explicitly released), `target` IS still held with `lease_overlap`.
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:peer-proto"),
        Some(json!({
            "agent": "t3:peer-proto",
            "task": peer_proto,
            "repo": REPO,
            "globs": ["crates/board-server/src/ops/dispatch.rs"]
        })),
    )
    .await;
    let (s, r_held) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-prior-rel",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r_held}");
    assert!(r_held["claimed"].as_array().unwrap().is_empty(), "{r_held}");
    assert_eq!(r_held["holds_summary"][0]["reason"], "lease_overlap");

    // Now release the peer's `ops/dispatch.rs` lease, leaving ONLY `board-proto/src/lib.rs` held.
    // Because `target` explicitly released `board-proto/src/lib.rs`, `target` MUST be claimed!
    let peer_leases = t
        .ok("GET", "/v1/leases?agent=t3:peer-proto", Some(WORKER), None)
        .await;
    let peer_dispatch_id = peer_leases
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["glob"] == "crates/board-server/src/ops/dispatch.rs")
        .unwrap()["id"]
        .as_i64()
        .unwrap();
    t.ok(
        "DELETE",
        &format!("/v1/leases/{peer_dispatch_id}"),
        Some("t3:peer-proto"),
        None,
    )
    .await;

    let (s, r_ok) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-prior-rel",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r_ok}");
    assert_eq!(r_ok["claimed"].as_array().unwrap().len(), 1, "{r_ok}");
    assert_eq!(r_ok["claimed"][0]["task_id"], target);
}

#[tokio::test]
async fn prior_lease_globs_restrict_to_latest_attempt_and_touched_review_paths() {
    let t = T::new();
    let tok = create_device(&t, "mac-prior-latest").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register("t3:worker2", Some(REPO), None).await;
    t.register("t3:peer-hold", Some(REPO), None).await;
    autopilot_board(&t, "plat", &[REPO], 4).await;

    // 1. Multi-attempt task: Run 1 speculatively leased `board-proto/src/lib.rs` + `daemon.rs`,
    //    Run 2 only leased `daemon.rs`. Only Run 2's globs should survive.
    let multi = t
        .task_with(
            WORKER,
            json!({
                "board": "plat",
                "title": "Latest attempt narrows globs",
                "body": "No file paths in body",
                "priority": "p2"
            }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &multi).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "task": multi,
            "repo": REPO,
            "globs": ["crates/board-proto/src/lib.rs", "crates/board/src/daemon.rs"]
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &multi, json!({ "status": "open" })).await.0,
        200
    );

    assert_eq!(t.claim("t3:worker2", &multi).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:worker2"),
        Some(json!({
            "agent": "t3:worker2",
            "task": multi,
            "repo": REPO,
            "globs": ["crates/board/src/daemon.rs"]
        })),
    )
    .await;
    assert_eq!(
        t.patch("t3:worker2", &multi, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    // 2. Single completed run reaching `review`: leased 2 files, only touched `ops/dispatch.rs`.
    let touched_only = t
        .task_with(
            WORKER,
            json!({
                "board": "plat",
                "title": "Review bounce narrows to touched paths",
                "body": "No file paths in body",
                "priority": "p2"
            }),
        )
        .await;
    assert_eq!(t.claim("t3:worker2", &touched_only).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:worker2"),
        Some(json!({
            "agent": "t3:worker2",
            "task": touched_only,
            "repo": REPO,
            "globs": [
                "crates/board-proto/src/lib.rs",
                "crates/board-server/src/ops/dispatch.rs"
            ]
        })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/touches",
        Some("t3:worker2"),
        Some(json!({
            "agent": "t3:worker2",
            "repo": REPO,
            "paths": ["crates/board-server/src/ops/dispatch.rs"]
        })),
    )
    .await;
    assert_eq!(
        t.patch("t3:worker2", &touched_only, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    assert_eq!(
        t.patch("t3:worker2", &touched_only, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    // Peer doing task holds `crates/board-proto/src/lib.rs` (neither task needs it anymore!).
    let peer = t.task("t3:peer-hold", "plat", "Active proto edit").await;
    assert_eq!(t.claim("t3:peer-hold", &peer).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:peer-hold"),
        Some(json!({
            "agent": "t3:peer-hold",
            "task": peer,
            "repo": REPO,
            "globs": ["crates/board-proto/src/lib.rs"]
        })),
    )
    .await;

    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-prior-latest",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 3
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let claimed_ids: Vec<&str> = r["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert!(
        claimed_ids.contains(&multi.as_str()),
        "latest attempt should drop stale board-proto glob: {r}"
    );
    assert!(
        claimed_ids.contains(&touched_only.as_str()),
        "completed review attempt should narrow to touched files: {r}"
    );
}

#[tokio::test]
async fn hot_file_reservation_prevents_lower_ranked_task_from_starving_top_ranked_waiter() {
    let t = T::new();
    let tok = create_device(&t, "mac-hot-res").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "hres", &[REPO], 4).await;

    // Active doing task currently holds `daemon.rs`.
    let active = t.task(WORKER, "hres", "Active daemon edit").await;
    assert_eq!(t.claim(WORKER, &active).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "task": active,
            "repo": REPO,
            "globs": ["crates/board/src/daemon.rs"]
        })),
    )
    .await;

    // Rank 1 needs `daemon.rs` + `tests/daemon.rs` (currently held by `active` on `daemon.rs`).
    let top_r1 = t
        .task_with(
            WORKER,
            json!({
                "board": "hres",
                "title": "Top ranked daemon work",
                "body": "Update `crates/board/src/daemon.rs` and `crates/board/tests/daemon.rs`",
                "priority": "p2",
                "rank": 1
            }),
        )
        .await;
    // Rank 5 wants `tests/daemon.rs` (disjoint from `active`, but would starve `top_r1` once
    // `active` finishes!).
    let low_hot = t
        .task_with(
            WORKER,
            json!({
                "board": "hres",
                "title": "Lower ranked hot test edit",
                "body": "Update `crates/board/tests/daemon.rs`",
                "priority": "p2",
                "rank": 5
            }),
        )
        .await;
    // Rank 6 is completely disjoint (`render.rs`) and SHOULD still be dispatched!
    let low_disjoint = t
        .task_with(
            WORKER,
            json!({
                "board": "hres",
                "title": "Disjoint render edit",
                "body": "Update `crates/board/src/render.rs`",
                "priority": "p2",
                "rank": 6
            }),
        )
        .await;

    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-hot-res",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 3
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let claimed = r["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "only disjoint task should claim while rank 1 reserves tests/daemon.rs: {r}"
    );
    assert_eq!(claimed[0]["task_id"], low_disjoint);
    assert_eq!(r["holds_summary"][0]["reason"], "lease_overlap");
    assert_eq!(r["holds_summary"][0]["count"], 2, "{r}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds \
             WHERE task_id = '{low_hot}' AND reason = 'lease_overlap' \
               AND detail LIKE '%reserved for higher-ranked waiting task%'"
        )),
        1,
        "low_hot should record a Trail Rule reservation hold"
    );

    // Once `active` finishes, `top_r1` claims immediately without being starved by `low_hot`.
    assert_eq!(t.done(WORKER, &active, check(0)).await.0, 200);
    let (s, r2) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-hot-res",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{r2}");
    let claimed2 = r2["claimed"].as_array().unwrap();
    assert_eq!(claimed2.len(), 1, "{r2}");
    assert_eq!(claimed2[0]["task_id"], top_r1);
}

#[tokio::test]
async fn top_ranked_lease_overlap_hold_ages_out_with_trail_record_and_resets_after_run() {
    let t = T::new();
    let tok = create_device(&t, "mac-ageout").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "ageo", &[REPO], 4).await;

    let active = t.task(WORKER, "ageo", "Long-running daemon edit").await;
    assert_eq!(t.claim(WORKER, &active).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "task": active,
            "repo": REPO,
            "globs": ["crates/board/src/daemon.rs"],
            "ttl_secs": 3600
        })),
    )
    .await;

    let top_r2 = t
        .task_with(
            WORKER,
            json!({
                "board": "ageo",
                "title": "Rank 2 daemon fix",
                "body": "Edit `crates/board/src/daemon.rs`",
                "priority": "p2",
                "rank": 2
            }),
        )
        .await;
    let low_r5 = t
        .task_with(
            WORKER,
            json!({
                "board": "ageo",
                "title": "Rank 5 daemon cleanup",
                "body": "Edit `crates/board/src/daemon.rs`",
                "priority": "p2",
                "rank": 5
            }),
        )
        .await;

    let claim_body = || {
        json!({
            "device": "mac-ageout",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        })
    };

    // t = 0: both held by `lease_overlap`.
    let (s, r0) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s, 200, "{r0}");
    assert!(r0["claimed"].as_array().unwrap().is_empty(), "{r0}");
    assert_eq!(r0["holds_summary"][0]["reason"], "lease_overlap");

    // t = 15m: still under the 30m age-out threshold.
    t.advance(TimeDelta::minutes(15));
    let (s, r15) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s, 200, "{r15}");
    assert!(r15["claimed"].as_array().unwrap().is_empty(), "{r15}");

    // t = 31m: rank 2 ages out and claims; rank 5 stays held!
    t.advance(TimeDelta::minutes(16));
    let (s, r31) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s, 200, "{r31}");
    let claimed31 = r31["claimed"].as_array().unwrap();
    assert_eq!(claimed31.len(), 1, "{r31}");
    assert_eq!(claimed31[0]["task_id"], top_r2);
    let run_id = claimed31[0]["run"]["id"].as_str().unwrap().to_owned();

    // Trail Rule: `run_created` event records `lease_overlap_aged_out` cause and wait duration.
    let ev_payload: String = t.state.db().read(t.state.now(), t.state.settings(), |cx| {
        Ok(cx.db.query_row(
            "SELECT payload FROM events WHERE task = ?1 AND type = 'run_created' ORDER BY seq DESC LIMIT 1",
            [top_r2.as_str()],
            |r| r.get(0),
        )?)
    }).unwrap();
    let ev: Value = serde_json::from_str(&ev_payload).unwrap();
    assert!(
        ev["lease_overlap_aged_out"]["waited_ms"].as_i64().unwrap() >= 30 * 60 * 1000,
        "expected aged-out trail payload: {ev}"
    );
    assert_eq!(
        ev["lease_overlap_aged_out"]["path"],
        "crates/board/src/daemon.rs"
    );
    assert_eq!(ev["lease_overlap_aged_out"]["holder"], active);

    // If that run fails after >30s (no spawn backoff) and `active` still holds the lease,
    // `top_r2` starts a fresh 30m hold timer (no spin-loop!) and records a fresh hold row.
    t.advance(TimeDelta::minutes(2));
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(2));
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "failed" })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::minutes(1));
    let (s, r_reset) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s, 200, "{r_reset}");
    assert!(
        r_reset["claimed"].as_array().unwrap().is_empty(),
        "post-run retry should restart fresh age-out window: {r_reset}"
    );
    let holds_for_top = t.count(&format!(
        "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{top_r2}' AND reason = 'lease_overlap'"
    ));
    assert_eq!(
        holds_for_top, 2,
        "fresh post-run lease_overlap hold should not be deduped against pre-run hold"
    );
    assert_ne!(low_r5, top_r2);
}

#[tokio::test]
async fn reservation_hold_does_not_prematurely_age_out_rank2_behind_rank1() {
    let t = T::new();
    let tok = create_device(&t, "mac-res-age").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register("t3:r1-worker", Some(REPO), None).await;
    autopilot_board(&t, "rage", &[REPO], 4).await;

    let active = t.task(WORKER, "rage", "Active daemon edit").await;
    assert_eq!(t.claim(WORKER, &active).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "task": active,
            "repo": REPO,
            "globs": ["crates/board/src/daemon.rs"],
            "ttl_secs": 3600
        })),
    )
    .await;

    let r1 = t
        .task_with(
            WORKER,
            json!({
                "board": "rage",
                "title": "Rank 1 daemon and tests",
                "body": "Edit `crates/board/src/daemon.rs` and `crates/board/tests/daemon.rs`",
                "priority": "p2",
                "rank": 1
            }),
        )
        .await;
    let r2 = t
        .task_with(
            WORKER,
            json!({
                "board": "rage",
                "title": "Rank 2 tests only",
                "body": "Edit `crates/board/tests/daemon.rs`",
                "priority": "p2",
                "rank": 2
            }),
        )
        .await;

    let claim_body = || {
        json!({
            "device": "mac-res-age",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        })
    };

    // t = 0: `r1` held by active lease `active`, `r2` held by `r1`'s reservation.
    let (s, res0) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s, 200, "{res0}");
    assert!(res0["claimed"].as_array().unwrap().is_empty(), "{res0}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds \
             WHERE task_id = '{r2}' AND reason = 'lease_overlap' \
               AND detail LIKE '%reserved for higher-ranked waiting task%'"
        )),
        1,
        "r2 should record a reservation hold at t = 0"
    );

    // t = 31m: `r1` ages out and claims; `r2` must NOT claim in the same burst.
    t.advance(TimeDelta::minutes(31));
    let (s, res31) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s, 200, "{res31}");
    let claimed31 = res31["claimed"].as_array().unwrap();
    assert_eq!(claimed31.len(), 1, "{res31}");
    assert_eq!(claimed31[0]["task_id"], r1);
    let r1_run_id = claimed31[0]["run"]["id"].as_str().unwrap().to_owned();

    // `r1` binds its worker agent, claims the task, and leases `tests/daemon.rs`.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r1_run_id}"),
            None,
            Some(json!({ "agent_id": "t3:r1-worker" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim("t3:r1-worker", &r1).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:r1-worker"),
        Some(json!({
            "agent": "t3:r1-worker",
            "task": r1,
            "repo": REPO,
            "globs": ["crates/board/tests/daemon.rs"],
            "ttl_secs": 3600
        })),
    )
    .await;

    // t = 32m: `r2`'s earlier reservation hold from t = 0 must NOT prematurely age out `r2`
    // against `r1`'s brand-new active lease!
    t.advance(TimeDelta::minutes(1));
    let (s, res32) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s, 200, "{res32}");
    assert!(
        res32["claimed"].as_array().unwrap().is_empty(),
        "r2 should wait for its own active-lease hold window against r1: {res32}"
    );
}

#[tokio::test]
async fn off_autopilot_board_dispatches_review_and_merge_without_starting_new_workers() {
    let t = T::new();
    let tok = create_device(&t, "mac-off-ap").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.board("manual-rev", &[REPO]).await;
    // Board starts with `autopilot: false` and `status: active`.
    let b = t.ok("GET", "/v1/boards/manual-rev", None, None).await;
    assert_eq!(b["autopilot"], false);
    assert_eq!(b["status"], "active");

    // 1. A ready `auto = true` task must NOT dispatch a `worker` when autopilot is off.
    let _ready_task = t
        .task_with(
            WORKER,
            json!({
                "board": "manual-rev",
                "title": "New ready task",
                "auto": true
            }),
        )
        .await;
    let (s, worker_claim) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-off-ap",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["worker", "goal", "curate", "triage"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{worker_claim}");
    assert!(
        worker_claim["claimed"].as_array().unwrap().is_empty(),
        "off-autopilot board must not start new workers: {worker_claim}"
    );

    // 2. A task parked in `review` with a PR note dispatches `review` even when autopilot is off.
    let review_task = make_reviewed_task(&t, "manual-rev", "Task needing review", None).await;
    let (s, rev_claim) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-off-ap",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["worker", "review", "merge"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{rev_claim}");
    let rev_arr = rev_claim["claimed"].as_array().unwrap();
    assert_eq!(rev_arr.len(), 1, "expected Review claim: {rev_claim}");
    assert_eq!(rev_arr[0]["run"]["kind"], "review");
    assert_eq!(rev_arr[0]["task_id"], review_task);

    // Complete the review run with a standing `review: pass` note.
    let rev_run_id = rev_arr[0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rev_run_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    // While the managed Review run is active (even if the owner ended), peers on the repo must
    // NOT be able to close (take=true) or drop the task out from under it, and snapshots must
    // suppress the "owner is gone and autopilot is off" alert.
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "ended" })),
    )
    .await;
    let peer = "t3:peer-off-ap";
    t.register(peer, Some(REPO), None).await;
    let ver_in_rev = t.get_task(&review_task).await["version"].as_i64().unwrap();
    let (done_status, done_body) = t
        .call(
            "POST",
            &format!("/v1/tasks/{review_task}/done"),
            Some(peer),
            Some(json!({
                "agent": peer,
                "version": ver_in_rev,
                "take": true,
                "evidence": check(0)
            })),
        )
        .await;
    assert_eq!(done_status.as_u16(), 409, "{done_body}");
    assert!(
        done_body["message"]
            .as_str()
            .unwrap_or("")
            .contains("a managed run is still active on it"),
        "{done_body}"
    );
    assert!(
        !done_body["next"]
            .as_str()
            .unwrap_or("")
            .contains("nobody runs this board"),
        "{done_body}"
    );
    let (drop_status, drop_body) = t
        .call(
            "PATCH",
            &format!("/v1/tasks/{review_task}"),
            Some(peer),
            Some(json!({
                "agent": peer,
                "version": ver_in_rev,
                "status": "dropped",
                "reason": "should not drop while review runs"
            })),
        )
        .await;
    assert_eq!(drop_status.as_u16(), 403, "{drop_body}");
    let snap_during_review = t
        .ok(
            "GET",
            &format!("/v1/snapshot?agent={peer}&kind=full"),
            Some(peer),
            None,
        )
        .await;
    assert!(
        !snap_during_review["text"]
            .as_str()
            .unwrap_or("")
            .contains(&format!("{review_task} is in review; its owner is gone")),
        "active managed Review must suppress unrun_review alert: {snap_during_review}"
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{review_task}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "review: pass — LGTM.\npr: https://github.com/example/repo/pull/1"
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rev_run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 3. After `review: pass`, the off-autopilot board dispatches `merge`.
    let (s, merge_claim) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-off-ap",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["worker", "review", "merge"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{merge_claim}");
    let merge_arr = merge_claim["claimed"].as_array().unwrap();
    assert_eq!(merge_arr.len(), 1, "expected Merge claim: {merge_claim}");
    assert_eq!(merge_arr[0]["run"]["kind"], "merge");
    assert_eq!(merge_arr[0]["task_id"], review_task);

    // Park the merge run in `waiting_external` and confirm sweep keeps it alive while active.
    let merge_run_id = merge_arr[0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{merge_run_id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{merge_run_id}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "checks pending", "poll_count": 1 }
            })),
        )
        .await
        .0,
        200
    );
    t.sweep_runs();
    let parked = t
        .ok("GET", &format!("/v1/runs/{merge_run_id}"), None, None)
        .await;
    assert_eq!(parked["state"], "waiting_external", "{parked}");
    let snap_during_merge_wait = t
        .ok(
            "GET",
            &format!("/v1/snapshot?agent={peer}&kind=full"),
            Some(peer),
            None,
        )
        .await;
    assert!(
        !snap_during_merge_wait["text"]
            .as_str()
            .unwrap_or("")
            .contains(&format!("{review_task} is in review; its owner is gone")),
        "parked waiting_external Merge must suppress unrun_review alert: {snap_during_merge_wait}"
    );

    // 4. Pausing the board blocks both Review and Merge dispatch.
    let review_task_2 = make_reviewed_task(&t, "manual-rev", "Paused review task", None).await;
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/boards/manual-rev",
            Some(json!({ "status": "paused" })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    t.advance(TimeDelta::minutes(10));
    let (s, paused_claim) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-off-ap",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "supported_kinds": ["worker", "review", "merge"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{paused_claim}");
    assert!(
        paused_claim["claimed"].as_array().unwrap().is_empty(),
        "paused board must dispatch neither Review nor Merge: {paused_claim}"
    );
    let _ = review_task_2;

    // 5. Closing the board cancels the parked waiting_external merge run on sweep.
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/boards/manual-rev",
            Some(json!({ "status": "closed" })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    t.sweep_runs();
    let closed_merge = t
        .ok("GET", &format!("/v1/runs/{merge_run_id}"), None, None)
        .await;
    assert_eq!(
        closed_merge["state"], "cancelled",
        "closing a board must cancel parked waiting_external merge runs: {closed_merge}"
    );
}

#[tokio::test]
async fn gone_asks_exempts_ended_quota_paused_agent_past_stale_cutoff() {
    let t = T::new();
    let tok = create_device(&t, "mac-hk").await;
    t.register(ASKER, Some(REPO), None).await;
    let paused_asker = "t3:asker-paused";
    t.register(paused_asker, Some(REPO), None).await;
    autopilot_board(&t, "quota-ask", &[REPO], 2).await;

    // 1. ASKER asks on a blocked task, user answers, ASKER hits quota pause (reset in 5 days)
    //    and T3 closes the idle session (state='ended' preserving future paused_until).
    let ended_task = t.task(ASKER, "quota-ask", "Ended quota-paused ask").await;
    assert_eq!(t.claim(ASKER, &ended_task).await.0, 200);
    assert_eq!(
        t.patch(
            ASKER,
            &ended_task,
            json!({ "status": "blocked", "blocked_reason": "need user choice" })
        )
        .await
        .0,
        200
    );
    let ended_ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(ASKER),
            Some(json!({
                "agent": ASKER,
                "board": "quota-ask",
                "task": ended_task,
                "kind": "decision",
                "question": "Which route?",
                "options": ["A", "B"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ended_ask_id}/answer"),
            Some(json!({ "answer": "A" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let reset_at = t.state.now() + TimeDelta::days(5);
    t.ok(
        "POST",
        &format!("/v1/agents/{ASKER}/state"),
        Some(ASKER),
        Some(json!({ "state": "paused", "paused_until": super::iso(reset_at) })),
    )
    .await;
    t.advance(TimeDelta::minutes(30));
    let ended = t
        .ok(
            "POST",
            &format!("/v1/agents/{ASKER}/state"),
            Some(ASKER),
            Some(json!({ "state": "ended" })),
        )
        .await;
    assert_eq!(ended["state"], "ended");
    assert!(!ended["paused_until"].is_null(), "{ended}");

    // 2. A second agent remains state='paused' with the same future paused_until.
    let paused_task = t.task(paused_asker, "quota-ask", "Paused quota ask").await;
    assert_eq!(t.claim(paused_asker, &paused_task).await.0, 200);
    assert_eq!(
        t.patch(
            paused_asker,
            &paused_task,
            json!({ "status": "blocked", "blocked_reason": "need user choice" })
        )
        .await
        .0,
        200
    );
    let paused_ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(paused_asker),
            Some(json!({
                "agent": paused_asker,
                "board": "quota-ask",
                "task": paused_task,
                "kind": "decision",
                "question": "Keep waiting?",
                "options": ["Yes", "No"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{paused_ask_id}/answer"),
            Some(json!({ "answer": "Yes" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.ok(
        "POST",
        &format!("/v1/agents/{paused_asker}/state"),
        Some(paused_asker),
        Some(json!({ "state": "paused", "paused_until": super::iso(reset_at) })),
    )
    .await;

    // Advance 30 hours: past the 24h stale cutoff, still well before the 5-day quota reset.
    // Neither the ended+future paused_until agent nor the paused+future paused_until agent
    // may be misclassified as gone.
    t.advance(TimeDelta::hours(30));
    let claim_body = || {
        json!({
            "device": "mac-hk",
            "free_units": 4,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["housekeeping"],
            "max_claims": 4
        })
    };
    let (s, resp) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "ended/paused agents with future paused_until must stay live past 24h cutoff: {resp}"
    );

    // Once the quota reset passes, both stale agents become gone and AnswerGoneAsker claims both.
    t.advance(TimeDelta::days(5));
    let (s, resp) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s, 200, "{resp}");
    let claimed = resp["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        2,
        "after paused_until expires, both answered asks must be claimed as gone: {resp}"
    );
    let mut got: Vec<(i64, &str)> = claimed
        .iter()
        .map(|c| {
            assert_eq!(c["housekeeping_action"]["action"], "answer_gone_asker");
            (
                c["housekeeping_action"]["ask_id"].as_i64().unwrap(),
                c["housekeeping_action"]["task_id"].as_str().unwrap(),
            )
        })
        .collect();
    got.sort_by_key(|&(id, _)| id);
    assert_eq!(
        got,
        vec![
            (ended_ask_id, ended_task.as_str()),
            (paused_ask_id, paused_task.as_str()),
        ]
    );
}

#[tokio::test]
async fn triage_noop_backoff_cap_cross_device_trail_note_and_rearm() {
    let t = T::new();
    let tok_pro = create_device(&t, "mac-pro").await;
    let tok_air = create_device(&t, "mac-air").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;

    let fb_resp = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({
                "about": "skills:sync",
                "signature": "schedule:agent-skills-sync:pro",
                "text": "Scheduled job failing (2x): com.example.agent-skills.sync\ndetails"
            })),
        )
        .await;
    let fb_id = fb_resp["task"]["id"].as_str().unwrap().to_owned();

    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let claim_body = |device: &str| {
        json!({
            "device": device,
            "free_units": 8,
            "runners": ["acp", "t3"],
            "supported_kinds": ["triage"],
            "max_claims": 2,
        })
    };

    // Advance past the 90s single-item triage debounce window.
    t.advance(TimeDelta::seconds(95));

    // 1. Walk through exponential backoff: 5m -> 15m -> 60m -> capped after 4th no-op run,
    //    alternating across `mac-pro` and `mac-air` to verify central cross-device enforcement.
    let mut latest_run_id = String::new();
    let steps: [(&str, &str, i64); 3] = [
        ("mac-pro", tok_pro.as_str(), 5 * 60),
        ("mac-air", tok_air.as_str(), 15 * 60),
        ("mac-pro", tok_pro.as_str(), 60 * 60),
    ];
    for (idx, (claimer, claimer_tok, backoff_secs)) in steps.iter().enumerate() {
        let (s, c) = claim_as(&t, claimer_tok, claim_body(claimer)).await;
        assert_eq!(s, 200, "{c}");
        let claimed = c["claimed"].as_array().unwrap();
        assert_eq!(claimed.len(), 1, "attempt {} must claim: {c}", idx + 1);
        assert_eq!(claimed[0]["run"]["kind"], "triage");
        assert_eq!(claimed[0]["tasks"], json!([fb_id]));
        let run_id = claimed[0]["run"]["id"].as_str().unwrap().to_owned();
        latest_run_id = run_id.clone();

        assert_eq!(
            send_as(
                &t,
                claimer_tok,
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                None,
                Some(json!({ "state": "running", "agent_id": REVIEWER })),
            )
            .await
            .0,
            200
        );
        assert_eq!(
            send_as(
                &t,
                claimer_tok,
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                None,
                Some(json!({ "state": "succeeded" })),
            )
            .await
            .0,
            200
        );

        // Immediately after no-op, neither device may re-dispatch.
        for (dev, tok) in [("mac-pro", &tok_pro), ("mac-air", &tok_air)] {
            let (s, r) = claim_as(&t, tok, claim_body(dev)).await;
            assert_eq!(s, 200, "{r}");
            assert!(
                r["claimed"].as_array().unwrap().is_empty(),
                "attempt {} immediate cross-device poll on {dev} must be backed off: {r}",
                idx + 1
            );
        }

        // Pure rank update must NOT clear the backoff.
        if idx == 0 {
            assert_eq!(
                t.patch(WORKER, &fb_id, json!({ "rank": 2 }))
                    .await
                    .0
                    .as_u16(),
                200
            );
        }

        // Still backed off 1 second before the backoff expires on both Macs.
        t.advance(TimeDelta::seconds(backoff_secs - 1));
        for (dev, tok) in [("mac-pro", &tok_pro), ("mac-air", &tok_air)] {
            let (s, r) = claim_as(&t, tok, claim_body(dev)).await;
            assert_eq!(s, 200, "{r}");
            assert!(
                r["claimed"].as_array().unwrap().is_empty(),
                "attempt {} poll at -1s on {dev} must still be backed off: {r}",
                idx + 1
            );
        }

        // Advance the final second so the next attempt becomes eligible.
        t.advance(TimeDelta::seconds(1));
    }

    // 4th consecutive no-op run on `mac-air` hits the cap.
    let (s, c4) = claim_as(&t, &tok_air, claim_body("mac-air")).await;
    assert_eq!(s, 200, "{c4}");
    assert_eq!(c4["claimed"].as_array().unwrap().len(), 1, "{c4}");
    let run4 = c4["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_ne!(run4, latest_run_id);
    assert_eq!(
        send_as(
            &t,
            &tok_air,
            "PATCH",
            &format!("/v1/runs/{run4}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_air,
            "PATCH",
            &format!("/v1/runs/{run4}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 2. Held indefinitely across both Macs (immediately, +2h, +24h), with exactly one Trail
    //    Rule hold note naming the no-op count, latest run id, and reason.
    for step_hours in [0, 2, 24] {
        if step_hours > 0 {
            t.advance(TimeDelta::hours(step_hours));
        }
        for (dev, tok) in [("mac-pro", &tok_pro), ("mac-air", &tok_air)] {
            let (s, r) = claim_as(&t, tok, claim_body(dev)).await;
            assert_eq!(s, 200, "{r}");
            assert!(
                r["claimed"].as_array().unwrap().is_empty(),
                "capped feedback item must stay held at +{step_hours}h on {dev}: {r}"
            );
        }
    }

    // Pure rank update must NOT wake the capped feedback item.
    assert_eq!(
        t.patch(WORKER, &fb_id, json!({ "rank": 1 }))
            .await
            .0
            .as_u16(),
        200
    );
    let (s, r_rank) = claim_as(&t, &tok_pro, claim_body("mac-pro")).await;
    assert_eq!(s, 200, "{r_rank}");
    assert!(
        r_rank["claimed"].as_array().unwrap().is_empty(),
        "rank-only update must not wake held feedback item: {r_rank}"
    );

    let detail = t
        .ok("GET", &format!("/v1/tasks/{fb_id}"), Some(WORKER), None)
        .await;
    let notes = detail["notes"].as_array().unwrap();
    assert_eq!(
        notes.len(),
        1,
        "capped feedback item must receive exactly one Trail Rule hold note across all polls: {notes:?}"
    );
    let hold_text = notes[0]["text"].as_str().unwrap();
    assert!(
        hold_text.contains("4 consecutive succeeded managed triage runs"),
        "hold note must record no-op count: {hold_text}"
    );
    assert!(
        hold_text.contains(&run4),
        "hold note must record latest run id {run4}: {hold_text}"
    );
    assert!(
        hold_text.contains("exited without resolving or mutating"),
        "hold note must record reason: {hold_text}"
    );

    // 3. Re-arming on a new note (even when followed by a post-terminal transcript PATCH on
    //    `run4`) resets the streak so the task dispatches immediately and a fresh no-op starts
    //    back at 5m backoff rather than re-capping immediately.
    t.ok(
        "POST",
        &format!("/v1/tasks/{fb_id}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Added diagnostic context from launchd log."
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok_air,
            "PATCH",
            &format!("/v1/runs/{run4}"),
            None,
            Some(json!({
                "transcript_uri": "s3://bucket/run4.jsonl",
                "transcript_sha256": "deadbeef0123456789"
            })),
        )
        .await
        .0,
        200
    );

    let (s, c5) = claim_as(&t, &tok_pro, claim_body("mac-pro")).await;
    assert_eq!(s, 200, "{c5}");
    assert_eq!(c5["claimed"][0]["tasks"], json!([fb_id]), "{c5}");
    let run5 = c5["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_pro,
            "PATCH",
            &format!("/v1/runs/{run5}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_pro,
            "PATCH",
            &format!("/v1/runs/{run5}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // Fresh no-op enters 5m backoff (NOT immediate cap): blocked at +4m59s, eligible at +5m.
    t.advance(TimeDelta::seconds(5 * 60 - 1));
    let (s, r_b5) = claim_as(&t, &tok_air, claim_body("mac-air")).await;
    assert_eq!(s, 200, "{r_b5}");
    assert!(r_b5["claimed"].as_array().unwrap().is_empty(), "{r_b5}");

    // 4. Re-arming on task edit (`PATCH /v1/tasks/{fb_id}`) clears the active 5m backoff
    //    immediately without waiting for the remaining second.
    assert_eq!(
        t.patch(WORKER, &fb_id, json!({ "priority": "p1" }))
            .await
            .0
            .as_u16(),
        200
    );
    let (s, c6) = claim_as(&t, &tok_air, claim_body("mac-air")).await;
    assert_eq!(s, 200, "{c6}");
    assert_eq!(c6["claimed"][0]["tasks"], json!([fb_id]), "{c6}");
    let run6 = c6["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_air,
            "PATCH",
            &format!("/v1/runs/{run6}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_air,
            "PATCH",
            &format!("/v1/runs/{run6}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 5. Re-arming on a new duplicate feedback report (both unthrottled 2nd report and
    //    sub-hour throttled 3rd report that updates `last_reported_at` without an event).
    let (s, r_b6) = claim_as(&t, &tok_pro, claim_body("mac-pro")).await;
    assert_eq!(s, 200, "{r_b6}");
    assert!(r_b6["claimed"].as_array().unwrap().is_empty(), "{r_b6}");

    t.ok(
        "POST",
        "/v1/feedback",
        Some(WORKER),
        Some(json!({
            "about": "skills:sync",
            "signature": "schedule:agent-skills-sync:pro",
            "text": "Scheduled job failing (3x): com.example.agent-skills.sync\nnew failure"
        })),
    )
    .await;
    let (s, c7) = claim_as(&t, &tok_pro, claim_body("mac-pro")).await;
    assert_eq!(s, 200, "{c7}");
    assert_eq!(c7["claimed"][0]["tasks"], json!([fb_id]), "{c7}");
    let run7 = c7["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok_pro,
            "PATCH",
            &format!("/v1/runs/{run7}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_pro,
            "PATCH",
            &format!("/v1/runs/{run7}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // Advance 10s (well within both the 5m backoff and 1h `note_reports` throttle) and send a
    // 3rd report; `last_reported_at` advances and immediately re-arms triage.
    t.advance(TimeDelta::seconds(10));
    let (s, r_b7) = claim_as(&t, &tok_air, claim_body("mac-air")).await;
    assert_eq!(s, 200, "{r_b7}");
    assert!(r_b7["claimed"].as_array().unwrap().is_empty(), "{r_b7}");

    t.ok(
        "POST",
        "/v1/feedback",
        Some(WORKER),
        Some(json!({
            "about": "skills:sync",
            "signature": "schedule:agent-skills-sync:pro",
            "text": "Scheduled job failing (4x): com.example.agent-skills.sync\nstill failing"
        })),
    )
    .await;
    let (s, c8) = claim_as(&t, &tok_air, claim_body("mac-air")).await;
    assert_eq!(s, 200, "{c8}");
    assert_eq!(
        c8["claimed"][0]["tasks"],
        json!([fb_id]),
        "throttled repeat feedback report must still re-arm triage via last_reported_at: {c8}"
    );
}

#[tokio::test]
async fn triage_noop_batch_partial_resolution_mutating_cancelled_and_goal_not_starved() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;

    let fb1 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Batch item one\ndetails" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let fb2 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "skills:rust", "text": "Batch item two\ndetails" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let claim_triage = || {
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "t3"],
            "supported_kinds": ["triage"],
            "max_claims": 2,
        })
    };

    t.advance(TimeDelta::seconds(95));
    let (s, c1) = claim_as(&t, &tok, claim_triage()).await;
    assert_eq!(s, 200, "{c1}");
    assert_eq!(c1["claimed"][0]["tasks"], json!([fb1, fb2]), "{c1}");
    let run1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // Triage run resolves `fb1` (the primary `runs.task_id`) and ignores `fb2` (only in
    // `run_created.payload.tasks`), then exits `succeeded`.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/feedback/{fb1}/resolve"),
            Some(json!({ "kind": "declined", "reason": "expected behavior" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // `fb2` was covered by the batch run and left untouched -> enters 5m backoff!
    let (s, r_fb2) = claim_as(&t, &tok, claim_triage()).await;
    assert_eq!(s, 200, "{r_fb2}");
    assert!(
        r_fb2["claimed"].as_array().unwrap().is_empty(),
        "batched secondary item fb2 must enter backoff after no-op batch run: {r_fb2}"
    );

    // A brand-new `fb3` dispatches independently without `fb2`.
    let fb3 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "t3", "text": "Fresh third item\ndetails" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.advance(TimeDelta::seconds(95));
    let (s, c3) = claim_as(&t, &tok, claim_triage()).await;
    assert_eq!(s, 200, "{c3}");
    assert_eq!(
        c3["claimed"][0]["tasks"],
        json!([fb3]),
        "fresh fb3 must dispatch while fb2 stays backed off: {c3}"
    );
    let run3 = c3["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // Cancelled triage run on `fb3` must NOT trigger no-op backoff.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    let (s, c3_retry) = claim_as(&t, &tok, claim_triage()).await;
    assert_eq!(s, 200, "{c3_retry}");
    assert_eq!(
        c3_retry["claimed"][0]["tasks"],
        json!([fb3]),
        "cancelled triage run must retry immediately: {c3_retry}"
    );
    let run3b = c3_retry["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Mutating triage run (writes a note during the run before exiting `succeeded`) must NOT
    // count as a no-op run.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3b}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{fb3}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "note",
            "text": "Investigated initial context; routing next."
        })),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3b}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, c3_after_mut) = claim_as(&t, &tok, claim_triage()).await;
    assert_eq!(s, 200, "{c3_after_mut}");
    assert_eq!(
        c3_after_mut["claimed"][0]["tasks"],
        json!([fb3]),
        "mutating triage run must not trigger no-op backoff: {c3_after_mut}"
    );
    let run3c = c3_after_mut["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3c}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/feedback/{fb3}/resolve"),
            Some(json!({ "kind": "declined", "reason": "cleanup fb3" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // Exhaust `fb2`'s remaining 3 no-op runs (already has 1 from `run1`) until capped, then
    // verify `Goal` review on `board-feedback` is NOT starved by the held item.
    for wait_mins in [5, 15, 60] {
        t.advance(TimeDelta::minutes(wait_mins));
        let (s, c) = claim_as(&t, &tok, claim_triage()).await;
        assert_eq!(s, 200, "{c}");
        assert_eq!(c["claimed"][0]["tasks"], json!([fb2]), "{c}");
        let rid = c["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{rid}"),
                None,
                Some(json!({ "state": "running", "agent_id": REVIEWER })),
            )
            .await
            .0,
            200
        );
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{rid}"),
                None,
                Some(json!({ "state": "succeeded" })),
            )
            .await
            .0,
            200
        );
    }

    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "kind": "project", "goal_review_every_secs": null })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let (s, cg) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "t3"],
            "supported_kinds": ["triage", "goal"],
            "max_claims": 2,
        }),
    )
    .await;
    assert_eq!(s, 200, "{cg}");
    let claimed = cg["claimed"].as_array().unwrap();
    assert_eq!(claimed.len(), 1, "{cg}");
    assert_eq!(
        claimed[0]["run"]["kind"], "goal",
        "capped feedback item must neither re-dispatch triage nor starve goal review: {cg}"
    );
    let fb2_detail = t
        .ok("GET", &format!("/v1/tasks/{fb2}"), Some(WORKER), None)
        .await;
    let fb2_notes = fb2_detail["notes"].as_array().unwrap();
    assert_eq!(
        fb2_notes.len(),
        1,
        "capped batched feedback item must receive exactly one Trail Rule hold note: {fb2_notes:?}"
    );
    assert!(
        fb2_notes[0]["text"]
            .as_str()
            .unwrap()
            .contains("4 consecutive succeeded managed triage runs"),
        "{fb2_notes:?}"
    );
}

#[tokio::test]
async fn prose_broad_globs_and_markdown_bold_do_not_trigger_false_lease_overlap_or_reservation() {
    let t = T::new();
    let tok = create_device(&t, "mac-broad-glob").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "bglob", &[REPO], 4).await;

    // Active doing task holds a specific file under `infra/github-runners/` and `crates/`.
    let active = t.task(WORKER, "bglob", "Active runner edit").await;
    assert_eq!(t.claim(WORKER, &active).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "task": active,
            "repo": REPO,
            "globs": [
                "infra/github-runners/image/job-started.sh",
                "crates/board-server/src/ops/dispatch.rs"
            ]
        })),
    )
    .await;

    // 1. Top-ranked task mentioning single-segment prose directories (`infra/`, `crates/`),
    //    single-segment wildcards (`infra/*`, `crates/**`), leading wildcards (`**/models--*`),
    //    and Markdown bold rates (`**1.55/day**`), plus an unrelated exact file (`infra/ansible/site.yml`).
    //    None of these should falsely collide with `active`'s leases!
    let prose_broad = t
        .task_with(
            WORKER,
            json!({
                "board": "bglob",
                "title": "Top ranked prose broad tokens",
                "body": "Files are tracked in `infra/` and `crates/` (7 `infra/*` bundles, `crates/**`, exclude `**/models--*`, rate **1.55/day**). Edit **infra/ansible/site.yml**.",
                "priority": "p2",
                "rank": 1
            }),
        )
        .await;

    // 2. Sibling task under `infra/ciwatch/compose.json` that would previously have been frozen
    //    by `prose_broad` reserving `infra/**` or `**1.55/day**`.
    let sibling_infra = t
        .task_with(
            WORKER,
            json!({
                "board": "bglob",
                "title": "Disjoint ciwatch compose pin",
                "body": "Update `infra/ciwatch/compose.json` digest",
                "priority": "p3",
                "rank": 1
            }),
        )
        .await;

    // 3. Task with a legitimate 2-segment directory mention (`infra/github-runners/`) SHOULD
    //    still be held by `lease_overlap` against `active`'s lease in `infra/github-runners/`.
    let scoped_subdir = t
        .task_with(
            WORKER,
            json!({
                "board": "bglob",
                "title": "Scoped github-runners subdir edit",
                "body": "Update scripts under `infra/github-runners/`",
                "priority": "p2",
                "rank": 2
            }),
        )
        .await;

    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-broad-glob",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 3
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let claimed_ids: Vec<&str> = r["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert!(
        claimed_ids.contains(&prose_broad.as_str()),
        "broad prose tokens must not trigger false lease_overlap: {r}"
    );
    assert!(
        claimed_ids.contains(&sibling_infra.as_str()),
        "sibling infra task must not be frozen by broad prose tokens: {r}"
    );
    assert!(
        !claimed_ids.contains(&scoped_subdir.as_str()),
        "scoped 2-segment subdir `infra/github-runners/` must still hold on active lease overlap: {r}"
    );
    assert_eq!(r["holds_summary"][0]["reason"], "lease_overlap");
    assert_eq!(r["holds_summary"][0]["count"], 1, "{r}");
}

#[tokio::test]
async fn hot_file_reservation_skips_broad_prior_lease_globs() {
    let t = T::new();
    let tok = create_device(&t, "mac-broad-res").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register("t3:peer-active", Some(REPO), None).await;
    autopilot_board(&t, "bres", &[REPO], 4).await;

    // Top-ranked task had a prior worker attempt that leased a broad `infra/**` glob alongside
    // a specific hot file `infra/monitoring/alerts.yml`.
    let top_waiter = t
        .task_with(
            WORKER,
            json!({
                "board": "bres",
                "title": "Top waiter with broad prior lease",
                "body": "Update `infra/monitoring/alerts.yml`",
                "priority": "p2",
                "rank": 1
            }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &top_waiter).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "task": top_waiter,
            "repo": REPO,
            "globs": ["infra/**", "infra/monitoring/alerts.yml"]
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &top_waiter, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    // Peer doing task currently holds `infra/monitoring/alerts.yml`, holding `top_waiter`.
    let peer = t.task("t3:peer-active", "bres", "Active alerts edit").await;
    assert_eq!(t.claim("t3:peer-active", &peer).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:peer-active"),
        Some(json!({
            "agent": "t3:peer-active",
            "task": peer,
            "repo": REPO,
            "globs": ["infra/monitoring/alerts.yml"]
        })),
    )
    .await;

    // Unrelated lower-ranked task under `infra/ciwatch/compose.json` MUST NOT be frozen by
    // `top_waiter`'s broad `infra/**` prior lease.
    let disjoint_infra = t
        .task_with(
            WORKER,
            json!({
                "board": "bres",
                "title": "Unrelated ciwatch pin",
                "body": "Update `infra/ciwatch/compose.json`",
                "priority": "p3",
                "rank": 1
            }),
        )
        .await;

    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-broad-res",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let claimed_ids: Vec<&str> = r["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        claimed_ids,
        vec![disjoint_infra.as_str()],
        "hot-file reservation must skip repo-wide `infra/**` glob while still holding top_waiter: {r}"
    );

    // Once `peer` finishes, a multi-claim call claiming `top_waiter` (which still carries the
    // broad `infra/**` prior lease) alongside a second disjoint sibling must NOT propagate
    // `infra/**` into same-call `active_doing_leases` and falsely hold the sibling!
    assert_eq!(t.done("t3:peer-active", &peer, check(0)).await.0, 200);
    let disjoint_infra_2 = t
        .task_with(
            WORKER,
            json!({
                "board": "bres",
                "title": "Second unrelated infra edit",
                "body": "Update `infra/vault/config.hcl` and `infra/vault/README.md`",
                "priority": "p3",
                "rank": 2
            }),
        )
        .await;
    let (s2, r2) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-broad-res",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s2, 200, "{r2}");
    let claimed_ids_2: Vec<&str> = r2["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert!(
        claimed_ids_2.contains(&top_waiter.as_str())
            && claimed_ids_2.contains(&disjoint_infra_2.as_str()),
        "same-call active_doing_leases must skip repo-wide `infra/**` prior lease: {r2}"
    );
}

#[tokio::test]
async fn stale_open_pr_rework_escalates_priority_at_24h_and_48h_with_trail_record() {
    let t = T::new();
    let tok = create_device(&t, "mac-wip-age").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(DISPATCH_MAC, Some(REPO), None).await;
    autopilot_board(&t, "wipage", &[REPO], 4).await;

    // t = 0h: create an unstarted P3 backlog task (negative control), a P3 task whose proposal
    // mentions an unrelated PR URL (anti-backdating negative control), and a P3 task that opens
    // a real PR now (will reach 49h WIP age).
    let old_backlog_p3 = t
        .task_with(
            WORKER,
            json!({ "board": "wipage", "title": "Old unstarted P3 backlog", "priority": "p3", "size": "l" }),
        )
        .await;
    let prework_pr_mention_p3 = t
        .task_with(
            WORKER,
            json!({ "board": "wipage", "title": "P3 with old proposal PR link", "priority": "p3", "size": "l" }),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{prework_pr_mention_p3}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "verdict: accept (related to https://github.com/example/repo/pull/1)"
        })),
    )
    .await;

    let rework_49h_p3 = t
        .task_with(
            WORKER,
            json!({ "board": "wipage", "title": "49h stale P3 PR rework", "priority": "p3", "size": "l" }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &rework_49h_p3).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{rework_49h_p3}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Opened draft PR https://github.com/example/repo/pull/266"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &rework_49h_p3, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    // t = 24h: open a second P3 PR and bounce it via `review: fail` (will reach 25h WIP age).
    t.advance(TimeDelta::hours(24));
    let rework_25h_p3 = t
        .task_with(
            WORKER,
            json!({ "board": "wipage", "title": "25h stale P3 PR rework", "priority": "p3", "size": "l" }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &rework_25h_p3).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{rework_25h_p3}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Opened draft PR https://github.com/example/repo/pull/267"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &rework_25h_p3, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{rework_25h_p3}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "review: fail — add missing unit test"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &rework_25h_p3, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    // t = 48h: bounce `rework_49h_p3` back to `open` via dispatcher `review: void` (resets
    // `task.ready_at`/`updated_at` to t=48h, but `wip_since_ms` must stay anchored at t=0h).
    // Also claim `prework_pr_mention_p3` now and open its real PR at t=48h so its WIP age at
    // t=49h is 1h (NOT 49h from the proposal PR mention at t=0h).
    t.advance(TimeDelta::hours(24));
    t.ok(
        "POST",
        &format!("/v1/tasks/{rework_49h_p3}/notes"),
        Some(DISPATCH_MAC),
        Some(json!({
            "agent": DISPATCH_MAC,
            "kind": "decision",
            "text": "decision: review: void. PR https://github.com/example/repo/pull/266 conflicts with main."
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &rework_49h_p3, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    assert_eq!(t.claim(WORKER, &prework_pr_mention_p3).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{prework_pr_mention_p3}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Opened draft PR https://github.com/example/repo/pull/268"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &prework_pr_mention_p3, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    // t = 49h: create fresh P1 rank 1, fresh P2 rank 1, and an expedited P3 task.
    t.advance(TimeDelta::hours(1));
    let fresh_p1_r1 = t
        .task_with(
            WORKER,
            json!({ "board": "wipage", "title": "Fresh P1 rank 1", "priority": "p1", "rank": 1, "size": "s" }),
        )
        .await;
    let fresh_p2_r1 = t
        .task_with(
            WORKER,
            json!({ "board": "wipage", "title": "Fresh P2 rank 1", "priority": "p2", "rank": 1, "size": "s" }),
        )
        .await;
    let expedited_p3 = t
        .task_with(
            WORKER,
            json!({ "board": "wipage", "title": "Expedited P3", "priority": "p3", "size": "s" }),
        )
        .await;
    let ver = t.get_task(&expedited_p3).await["version"].as_i64().unwrap();
    let (es, ev) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{expedited_p3}"),
            Some(json!({ "version": ver, "expedited": true })),
        )
        .await;
    assert_eq!(es.as_u16(), 200, "{ev}");

    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-wip-age",
            "free_units": 30,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let claimed1 = r["claimed"].as_array().unwrap().clone();
    let ids1: Vec<&str> = claimed1
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids1,
        vec![
            expedited_p3.as_str(),
            rework_49h_p3.as_str(),
            fresh_p1_r1.as_str(),
            rework_25h_p3.as_str(),
        ],
        "first wave (parallel_tasks=4) must claim expedited > 49h stale P3 PR (P1+rework) > fresh P1 r1 > 25h stale P3 PR (P2+rework): {r}"
    );

    // Complete first wave so the remaining 3 tasks can be claimed in strict order.
    for c in &claimed1 {
        let rid = c["run"]["id"].as_str().unwrap();
        let tid = c["task_id"].as_str().unwrap();
        let (ps, pv) = send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rid}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await;
        assert_eq!(ps, 200, "{pv}");
        assert_eq!(t.claim(WORKER, tid).await.0, 200);
        assert_eq!(t.done(WORKER, tid, check(0)).await.0, 200);
    }

    let (s2, r2) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-wip-age",
            "free_units": 30,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s2, 200, "{r2}");
    let claimed2 = r2["claimed"].as_array().unwrap().clone();
    let ids2: Vec<&str> = claimed2
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids2,
        vec![
            fresh_p2_r1.as_str(),
            prework_pr_mention_p3.as_str(),
            old_backlog_p3.as_str(),
        ],
        "second wave must claim fresh P2 r1 > 1h rework (not backdated by pre-work PR mention) > 49h unstarted P3 backlog: {r2}"
    );

    let claimed: Vec<Value> = claimed1.into_iter().chain(claimed2).collect();

    // Verify Trail Rule `wip_age_promotion` records on `run_created` events.
    let run_id_for = |tid: &str| {
        claimed
            .iter()
            .find(|c| c["task_id"].as_str() == Some(tid))
            .unwrap()["run"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let events = t
        .ok("GET", "/v1/events?board=wipage&limit=100", None, None)
        .await;
    let find_run_created = |run_id: &str| {
        events["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["type"] == "run_created" && e["payload"]["run_id"] == run_id)
            .cloned()
            .unwrap_or_else(|| panic!("missing run_created event for {run_id}"))
    };

    let evt_49h = find_run_created(&run_id_for(&rework_49h_p3));
    assert_eq!(evt_49h["payload"]["rework"], true);
    assert_eq!(evt_49h["payload"]["wip_age_promotion"]["from"], "p3");
    assert_eq!(evt_49h["payload"]["wip_age_promotion"]["to"], "p1");
    assert!(
        evt_49h["payload"]["wip_age_promotion"]["wip_age_ms"]
            .as_i64()
            .unwrap()
            >= 49 * 3_600_000,
        "expected >= 49h wip_age_ms: {evt_49h}"
    );
    assert!(evt_49h["payload"]["wip_age_promotion"]["wip_since"].is_string());

    let evt_25h = find_run_created(&run_id_for(&rework_25h_p3));
    assert_eq!(evt_25h["payload"]["rework"], true);
    assert_eq!(evt_25h["payload"]["wip_age_promotion"]["from"], "p3");
    assert_eq!(evt_25h["payload"]["wip_age_promotion"]["to"], "p2");
    assert!(
        evt_25h["payload"]["wip_age_promotion"]["wip_age_ms"]
            .as_i64()
            .unwrap()
            >= 25 * 3_600_000,
        "expected >= 25h wip_age_ms: {evt_25h}"
    );

    for tid in [
        &prework_pr_mention_p3,
        &old_backlog_p3,
        &fresh_p1_r1,
        &fresh_p2_r1,
    ] {
        let evt = find_run_created(&run_id_for(tid));
        assert!(
            evt["payload"].get("wip_age_promotion").is_none(),
            "{tid} must not receive wip_age_promotion: {evt}"
        );
    }
}

#[tokio::test]
async fn stale_open_pr_escalates_priority_in_pre_merge_review_and_merge() {
    let t = T::new();
    let tok = create_device(&t, "mac-wip-rm").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(DISPATCH_MAC, Some(REPO), None).await;
    autopilot_board(&t, "wiprm", &[REPO], 4).await;

    // Helper to record a registered review run + `review: pass` decision note.
    let record_pass = |task_id: String, pr_url: &'static str| {
        let t = &t;
        async move {
            let rev_run = t
                .ok(
                    "POST",
                    "/v1/runs",
                    Some(DISPATCH_MAC),
                    Some(json!({
                        "task_id": task_id,
                        "kind": "review",
                        "device": "mac",
                        "runner": "acp",
                        "agent_id": REVIEWER,
                        "state": "running"
                    })),
                )
                .await;
            let run_id = rev_run["id"].as_str().unwrap();
            t.ok(
                "POST",
                &format!("/v1/tasks/{task_id}/notes"),
                Some(REVIEWER),
                Some(json!({
                    "agent": REVIEWER,
                    "kind": "decision",
                    "text": format!("review: pass. LGTM\npr: {pr_url}")
                })),
            )
            .await;
            t.ok(
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                Some(DISPATCH_MAC),
                Some(json!({ "state": "succeeded" })),
            )
            .await;
        }
    };

    // t = 0h: open two P3 unranked PRs (one will await Review, one will await Merge) plus a
    // P3 task with only a pre-work proposal PR mention (anti-backdating negative control).
    let old_p3_review = t
        .task_with(
            WORKER,
            json!({ "board": "wiprm", "title": "Old P3 awaiting review", "priority": "p3" }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &old_p3_review).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{old_p3_review}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/301"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &old_p3_review, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    let old_p3_merge = t
        .task_with(
            WORKER,
            json!({ "board": "wiprm", "title": "Old P3 awaiting merge", "priority": "p3" }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &old_p3_merge).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{old_p3_merge}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/302"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &old_p3_merge, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    let prework_mention_review = t
        .task_with(
            WORKER,
            json!({ "board": "wiprm", "title": "Fresh P3 with old proposal PR link", "priority": "p3" }),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{prework_mention_review}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "verdict: accept (context https://github.com/example/repo/pull/1)"
        })),
    )
    .await;

    // t = 49h: bounce `old_p3_review` to `open` and back to `review` (so `task.updated_at` is
    // now, proving WIP age stays anchored at t=0h), pass review on `old_p3_merge` now, claim
    // `prework_mention_review` now, and open fresh P2 rank 1 Review & Merge siblings.
    t.advance(TimeDelta::hours(49));
    assert_eq!(
        t.patch(WORKER, &old_p3_review, json!({ "status": "open" }))
            .await
            .0,
        200
    );
    assert_eq!(t.claim(WORKER, &old_p3_review).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &old_p3_review, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    record_pass(
        old_p3_merge.clone(),
        "https://github.com/example/repo/pull/302",
    )
    .await;

    assert_eq!(t.claim(WORKER, &prework_mention_review).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{prework_mention_review}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/303"
        })),
    )
    .await;
    assert_eq!(
        t.patch(
            WORKER,
            &prework_mention_review,
            json!({ "status": "review" })
        )
        .await
        .0,
        200
    );

    let fresh_p2_review = t
        .task_with(
            WORKER,
            json!({ "board": "wiprm", "title": "Fresh P2 rank 1 review", "priority": "p2", "rank": 1 }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &fresh_p2_review).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{fresh_p2_review}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/304"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &fresh_p2_review, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    let fresh_p2_merge = t
        .task_with(
            WORKER,
            json!({ "board": "wiprm", "title": "Fresh P2 rank 1 merge", "priority": "p2", "rank": 1 }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &fresh_p2_merge).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{fresh_p2_merge}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/305"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &fresh_p2_merge, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    record_pass(
        fresh_p2_merge.clone(),
        "https://github.com/example/repo/pull/305",
    )
    .await;

    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "idle" })),
    )
    .await;

    // 1. Pre-merge Merge (`repo:<repo>:merge` max 1): 49h unranked P3 beats fresh P2 rank 1.
    let (sm, rm) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-wip-rm",
            "free_units": 10,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["merge"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(sm, 200, "{rm}");
    let merge_claimed = rm["claimed"].as_array().unwrap();
    assert_eq!(merge_claimed.len(), 1, "{rm}");
    assert_eq!(
        merge_claimed[0]["task_id"].as_str(),
        Some(old_p3_merge.as_str()),
        "49h stale P3 PR must claim repo merge lock ahead of fresh P2 rank 1 PR: {rm}"
    );
    let merge_run_id = merge_claimed[0]["run"]["id"].as_str().unwrap().to_owned();

    // 2. Pre-merge Review (default per-board judge cap = 2): 49h unranked P3 beats fresh P2
    //    rank 1, and fresh P3 with an old pre-work proposal PR mention stays behind both.
    let (sr, rr) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-wip-rm",
            "free_units": 10,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["review"],
            "max_claims": 3
        }),
    )
    .await;
    assert_eq!(sr, 200, "{rr}");
    let review_claimed_1 = rr["claimed"].as_array().unwrap().clone();
    let review_ids_1: Vec<&str> = review_claimed_1
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        review_ids_1,
        vec![old_p3_review.as_str(), fresh_p2_review.as_str()],
        "expected top-2 reviews to be 49h stale P3 PR > fresh P2 rank 1 (holding fresh P3 with old proposal PR link behind them): {rr}"
    );
    // Complete one active review so `prework_mention_review` is claimed next without promotion.
    let finished_rev_id = review_claimed_1[1]["run"]["id"].as_str().unwrap();
    let (fs, fv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{finished_rev_id}"),
        None,
        Some(json!({ "state": "cancelled" })),
    )
    .await;
    assert_eq!(fs, 200, "{fv}");
    assert_eq!(t.done(WORKER, &fresh_p2_review, check(0)).await.0, 200);

    let (sr2, rr2) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-wip-rm",
            "free_units": 10,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["review"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(sr2, 200, "{rr2}");
    let review_claimed_2 = rr2["claimed"].as_array().unwrap().clone();
    assert_eq!(
        review_claimed_2
            .iter()
            .map(|c| c["task_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![prework_mention_review.as_str()],
        "remaining fresh P3 with old proposal PR link must claim after the first two: {rr2}"
    );
    let review_claimed: Vec<Value> = review_claimed_1
        .into_iter()
        .chain(review_claimed_2)
        .collect();

    // Verify Trail Rule `wip_age_promotion` on Merge and Review `run_created` events.
    let events = t
        .ok("GET", "/v1/events?board=wiprm&limit=100", None, None)
        .await;
    let find_run_created = |run_id: &str| {
        events["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["type"] == "run_created" && e["payload"]["run_id"] == run_id)
            .cloned()
            .unwrap_or_else(|| panic!("missing run_created event for {run_id}"))
    };
    let merge_evt = find_run_created(&merge_run_id);
    assert_eq!(merge_evt["payload"]["wip_age_promotion"]["from"], "p3");
    assert_eq!(merge_evt["payload"]["wip_age_promotion"]["to"], "p1");

    let old_rev_run = review_claimed[0]["run"]["id"].as_str().unwrap();
    let old_rev_evt = find_run_created(old_rev_run);
    assert_eq!(old_rev_evt["payload"]["wip_age_promotion"]["from"], "p3");
    assert_eq!(old_rev_evt["payload"]["wip_age_promotion"]["to"], "p1");

    for c in &review_claimed[1..] {
        let rid = c["run"]["id"].as_str().unwrap();
        let evt = find_run_created(rid);
        assert!(
            evt["payload"].get("wip_age_promotion").is_none(),
            "fresh review run must not receive wip_age_promotion: {evt}"
        );
    }
}

#[tokio::test]
async fn stale_wip_handles_pr_none_review_edits_blocked_to_doing_and_tied_merge_heads() {
    let t = T::new();
    let tok = create_device(&t, "mac-wip-edge").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(DISPATCH_MAC, Some(REPO), None).await;
    autopilot_board(&t, "wipedge", &[REPO], 4).await;

    // 1. `pr: none` task parked in `review` at t=0h without any PR URL or review run yet.
    //    A metadata edit at t=49h bumps `task.updated_at`, but `wip_since_ms` must stay anchored
    //    at the `-> review` transition event so it still promotes P3 -> P1.
    let pr_none_review = t
        .task_with(
            WORKER,
            json!({ "board": "wipedge", "title": "PR-none review task", "priority": "p3" }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &pr_none_review).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &pr_none_review, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{pr_none_review}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "note", "text": "pr: none" })),
    )
    .await;

    // 2. Task started via `blocked -> doing` (`task_updated` with `$.to = 'doing'`, no
    //    `task_claimed` event or managed worker run), opens a PR at t=0h, then returns to `open`.
    let blocked_to_doing = t
        .task_with(
            WORKER,
            json!({
                "board": "wipedge",
                "title": "Blocked-to-doing PR rework",
                "priority": "p3"
            }),
        )
        .await;
    let (bs, bv) = t
        .patch(
            WORKER,
            &blocked_to_doing,
            json!({ "status": "blocked", "blocked_reason": "waiting on env" }),
        )
        .await;
    assert_eq!(bs, 200, "{bv}");
    let (ds, dv) = t
        .patch(
            WORKER,
            &blocked_to_doing,
            json!({ "status": "doing", "owner": WORKER }),
        )
        .await;
    assert_eq!(ds, 200, "{dv}");
    t.ok(
        "POST",
        &format!("/v1/tasks/{blocked_to_doing}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Opened PR https://github.com/example/repo/pull/401"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &blocked_to_doing, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    // 3. Old P3 PR that will later tie with a fresh P2 PR on `waiting_merge_active_since_ms`
    //    in `active_merge_head_by_repo` (verifying `enumerate_candidates` and `commit_claim`'s
    //    `load_active_merge_heads_by_repo` agree on WIP-age-promoted priority).
    let old_tied_merge = t
        .task_with(
            WORKER,
            json!({ "board": "wipedge", "title": "Old P3 tied merge head", "priority": "p3" }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &old_tied_merge).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{old_tied_merge}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/402"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &old_tied_merge, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    // Advance 49h: edit `pr_none_review`'s title (bumps `updated_at` to now), create a fresh
    // P2 rank 1 review sibling, create a fresh P2 rank 1 worker sibling, and set up two
    // serializing `waiting_external` `branch_updated` merge runs with identical `first_deferred_at`.
    t.advance(TimeDelta::hours(49));
    assert_eq!(
        t.patch(
            WORKER,
            &pr_none_review,
            json!({ "title": "PR-none review task (edited at 49h)" })
        )
        .await
        .0,
        200
    );

    let fresh_p2_review = t
        .task_with(
            WORKER,
            json!({ "board": "wipedge", "title": "Fresh P2 rank 1 review", "priority": "p2", "rank": 1 }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &fresh_p2_review).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &fresh_p2_review, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{fresh_p2_review}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "note", "text": "pr: none" })),
    )
    .await;

    let fresh_p2_worker = t
        .task_with(
            WORKER,
            json!({ "board": "wipedge", "title": "Fresh P2 rank 1 worker", "priority": "p2", "rank": 1 }),
        )
        .await;

    let fresh_tied_merge = t
        .task_with(
            WORKER,
            json!({ "board": "wipedge", "title": "Fresh P2 tied merge head", "priority": "p2", "rank": 1 }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &fresh_tied_merge).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{fresh_tied_merge}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/repo/pull/403"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &fresh_tied_merge, json!({ "status": "review" }))
            .await
            .0,
        200
    );

    // Record standing `review: pass` on both merge tasks and park both in `waiting_external`
    // with `branch_updated: true` and identical `first_deferred_at`, then advance past cooldown.
    for (tid, pr_url) in [
        (&old_tied_merge, "https://github.com/example/repo/pull/402"),
        (
            &fresh_tied_merge,
            "https://github.com/example/repo/pull/403",
        ),
    ] {
        let rev = t
            .ok(
                "POST",
                "/v1/runs",
                Some(DISPATCH_MAC),
                Some(json!({
                    "task_id": tid,
                    "kind": "review",
                    "device": "mac",
                    "runner": "acp",
                    "agent_id": REVIEWER,
                    "state": "running"
                })),
            )
            .await;
        t.ok(
            "POST",
            &format!("/v1/tasks/{tid}/notes"),
            Some(REVIEWER),
            Some(json!({
                "agent": REVIEWER,
                "kind": "decision",
                "text": format!("review: pass. LGTM\npr: {pr_url}")
            })),
        )
        .await;
        t.ok(
            "PATCH",
            &format!("/v1/runs/{}", rev["id"].as_str().unwrap()),
            Some(DISPATCH_MAC),
            Some(json!({ "state": "succeeded" })),
        )
        .await;

        let merge_run = t
            .ok(
                "POST",
                "/v1/runs",
                Some(DISPATCH_MAC),
                Some(json!({
                    "task_id": tid,
                    "kind": "merge",
                    "device": "mac",
                    "runner": "deterministic",
                    "agent_id": DISPATCH_MAC,
                    "state": "running"
                })),
            )
            .await;
        t.ok(
            "PATCH",
            &format!("/v1/runs/{}", merge_run["id"].as_str().unwrap()),
            Some(DISPATCH_MAC),
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "branch_updated": true,
                    "first_deferred_at": "2026-11-08T13:00:00Z",
                    "reason": "checks still pending"
                }
            })),
        )
        .await;
    }

    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "idle" })),
    )
    .await;
    // Advance past the 60s waiting-merge poll cooldown while staying within the 25m head cap.
    t.advance(TimeDelta::minutes(5));

    // A. Tied serializing merge heads: `enumerate_candidates` and `commit_claim` both pick
    //    `old_tied_merge` (49h stale P3 promoted to P1) and claim it cleanly without stalling.
    let (sm, rm) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-wip-edge",
            "free_units": 10,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["merge"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(sm, 200, "{rm}");
    let merge_claimed = rm["claimed"].as_array().unwrap();
    assert_eq!(
        merge_claimed
            .iter()
            .map(|c| c["task_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![old_tied_merge.as_str()],
        "tied serializing merge head must commit the 49h-promoted P3 task cleanly without stalling: {rm}"
    );

    // B. `pr: none` review task edited at 49h still beats fresh P2 rank 1 review.
    let (sr, rr) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-wip-edge",
            "free_units": 10,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["review"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(sr, 200, "{rr}");
    assert_eq!(
        rr["claimed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["task_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![pr_none_review.as_str(), fresh_p2_review.as_str()],
        "metadata edit must not reset pr:none review WIP age: {rr}"
    );

    // C. `blocked -> doing` task with PR opened 49h ago gets rework + P1 promotion and beats
    //    fresh P2 rank 1 worker.
    let (sw, rw) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-wip-edge",
            "free_units": 10,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(sw, 200, "{rw}");
    assert_eq!(
        rw["claimed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["task_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![blocked_to_doing.as_str(), fresh_p2_worker.as_str()],
        "blocked->doing PR task must receive rework boost and 49h P1 promotion: {rw}"
    );
}

#[tokio::test]
async fn auto_derived_path_conflict_keys_gate_concurrent_workers_and_allow_disjoint_parallel() {
    let t = T::new();
    let tok_a = create_device(&t, "mac-drv-a").await;
    let tok_b = create_device(&t, "mac-drv-b").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "drv", &[REPO], 4).await;

    // Task 1 names the target file ONLY in its title (empty body/acceptance/explicit conflict_keys).
    let t1 = t
        .task_with(
            WORKER,
            json!({
                "board": "drv",
                "title": "Fix `crates/board-server/src/ops/dispatch.rs` admission",
                "body": "",
                "priority": "p1"
            }),
        )
        .await;
    // Task 2 names the same file ONLY in its acceptance criteria.
    let t2 = t
        .task_with(
            WORKER,
            json!({
                "board": "drv",
                "title": "Refactor scheduler scoring",
                "body": "Tune scoring weights",
                "acceptance": "Changes in crates/board-server/src/ops/dispatch.rs pass cargo test",
                "priority": "p2"
            }),
        )
        .await;
    // Task 3 names a disjoint file and must dispatch in parallel alongside Task 1.
    let t3 = t
        .task_with(
            WORKER,
            json!({
                "board": "drv",
                "title": "Polish `crates/board/src/render.rs` output",
                "body": "Format columns",
                "priority": "p2"
            }),
        )
        .await;
    // Task 4 names a scoped subdir glob covering Task 1's file (tests glob overlap against
    // active derived path conflict_locks across separate claim calls).
    let _t4 = t
        .task_with(
            WORKER,
            json!({
                "board": "drv",
                "title": "Audit ops directory",
                "body": "Update modules under `crates/board-server/src/ops/`",
                "priority": "p3"
            }),
        )
        .await;

    // 1. Multi-claim on Device A: claims t1 + disjoint t3 in parallel; holds t2 & t4!
    let (s1, r1) = claim_as(
        &t,
        &tok_a,
        json!({
            "device": "mac-drv-a",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s1, 200, "{r1}");
    let claimed1 = r1["claimed"].as_array().unwrap();
    let ids1: Vec<&str> = claimed1
        .iter()
        .map(|c| c["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids1,
        vec![t1.as_str(), t3.as_str()],
        "disjoint task must claim in parallel while overlapping tasks are held: {r1}"
    );
    let expected_path_key = format!("repo:{REPO}:path:crates/board-server/src/ops/dispatch.rs");
    let t1_keys = claimed1[0]["conflict_keys"].as_array().unwrap();
    assert!(
        t1_keys
            .iter()
            .any(|k| k["key"] == expected_path_key && k["max"] == 1),
        "expected auto-derived path conflict_key on t1: {t1_keys:?}"
    );
    let run1_id = claimed1[0]["run"]["id"].as_str().unwrap().to_owned();

    // 2. Separate claim on Device B BEFORE Worker 1 creates any file lease:
    //    BOTH t2 (exact derived key) and t4 (scoped glob overlapping derived key) are held by
    //    `conflict_key` against Worker 1's active derived lock!
    let (s2, r2) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-drv-b",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s2, 200, "{r2}");
    assert!(
        r2["claimed"].as_array().unwrap().is_empty(),
        "overlapping workers must not boot while Worker 1 holds derived path lock: {r2}"
    );
    assert_eq!(r2["holds_summary"][0]["reason"], "conflict_key", "{r2}");
    assert_eq!(r2["holds_summary"][0]["count"], 2, "{r2}");

    // 3. Explicit conflict_keys disables auto-derivation of path keys on a disjoint task.
    let t_explicit = t
        .task_with(
            WORKER,
            json!({
                "board": "drv",
                "title": "Edit `crates/board-proto/src/lib.rs`",
                "conflict_keys": [{ "key": "custom:proto", "max": 1 }],
                "priority": "p1"
            }),
        )
        .await;
    let (se, re) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-drv-b",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(se, 200, "{re}");
    assert_eq!(re["claimed"][0]["task_id"], t_explicit);
    let exp_keys = re["claimed"][0]["conflict_keys"].as_array().unwrap();
    assert!(
        exp_keys
            .iter()
            .all(|k| !k["key"].as_str().unwrap().contains(":path:")),
        "explicit conflict_keys should suppress auto-derived path keys: {exp_keys:?}"
    );

    // 4. Once Worker 1 reaches terminal state (releasing derived conflict_locks), t2 claims immediately.
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok_a,
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &t1).await.0, 200);
    assert_eq!(t.done(WORKER, &t1, check(0)).await.0, 200);

    let (s3, r3) = claim_as(
        &t,
        &tok_b,
        json!({
            "device": "mac-drv-b",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s3, 200, "{r3}");
    assert_eq!(r3["claimed"][0]["task_id"], t2);
}

#[tokio::test]
async fn active_review_lease_gates_overlapping_open_worker_until_release_or_expiry() {
    let t = T::new();
    let tok = create_device(&t, "mac-rev-lease").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "revl", &[REPO], 4).await;

    // 1. Worker leases `dispatch.rs`, parks `rev1` in `review`, and goes idle (keeping its
    //    unexpired lease alive while the PR awaits review/merge).
    let rev1 = t.task(WORKER, "revl", "PR in review on dispatch.rs").await;
    assert_eq!(t.claim(WORKER, &rev1).await.0, 200);
    let l1 = t
        .ok(
            "POST",
            "/v1/leases",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "task": rev1,
                "repo": REPO,
                "globs": ["crates/board-server/src/ops/dispatch.rs"],
                "ttl_secs": 1800
            })),
        )
        .await;
    let l1_id = l1["leases"][0]["id"].as_i64().unwrap();
    assert_eq!(
        t.patch(WORKER, &rev1, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "idle" })),
    )
    .await;

    let overlapping = t
        .task_with(
            WORKER,
            json!({
                "board": "revl",
                "title": "Follow-up in crates/board-server/src/ops/dispatch.rs",
                "body": "",
                "priority": "p1"
            }),
        )
        .await;
    let disjoint = t
        .task_with(
            WORKER,
            json!({
                "board": "revl",
                "title": "Touch crates/board/src/render.rs",
                "body": "",
                "priority": "p2"
            }),
        )
        .await;

    // Disjoint claims in parallel; overlapping is held by the active `review` lease!
    let (s, r) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-rev-lease",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{r}");
    let claimed = r["claimed"].as_array().unwrap();
    assert_eq!(claimed.len(), 1, "{r}");
    assert_eq!(claimed[0]["task_id"], disjoint);
    assert_eq!(r["holds_summary"][0]["reason"], "lease_overlap", "{r}");

    // Explicitly releasing the review lease immediately allows `overlapping` to dispatch!
    t.ok("DELETE", &format!("/v1/leases/{l1_id}"), Some(WORKER), None)
        .await;
    let (s2, r2) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-rev-lease",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s2, 200, "{r2}");
    assert_eq!(r2["claimed"][0]["task_id"], overlapping);

    // 2. Expiry check: a short-TTL lease on a `review` task holds an overlapping worker while
    //    unexpired and unblocks immediately once `expires_at` passes.
    let rev2 = t.task(WORKER, "revl", "PR in review on daemon.rs").await;
    assert_eq!(t.claim(WORKER, &rev2).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "task": rev2,
            "repo": REPO,
            "globs": ["crates/board/src/daemon.rs"],
            "ttl_secs": 120
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &rev2, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    let wait_exp = t
        .task_with(
            WORKER,
            json!({
                "board": "revl",
                "title": "Edit `crates/board/src/daemon.rs`",
                "body": "",
                "priority": "p2"
            }),
        )
        .await;

    t.advance(TimeDelta::seconds(60));
    let (s3, r3) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-rev-lease",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s3, 200, "{r3}");
    assert!(r3["claimed"].as_array().unwrap().is_empty(), "{r3}");
    assert_eq!(r3["holds_summary"][0]["reason"], "lease_overlap", "{r3}");

    t.advance(TimeDelta::seconds(65));
    let (s4, r4) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-rev-lease",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s4, 200, "{r4}");
    assert_eq!(r4["claimed"][0]["task_id"], wait_exp);
}

#[tokio::test]
async fn lease_yield_suppression_prevents_spawn_and_yield_loop_until_lease_clears() {
    let t = T::new();
    let tok = create_device(&t, "mac-yield-loop").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register("t3:peer-a", Some(REPO), None).await;
    t.register("t3:peer-b", Some(REPO), None).await;
    autopilot_board(&t, "yloop", &[REPO], 4).await;

    // --- Case A: Worker leases, gets conflict with peer lease, explicitly releases its own
    //     lease, and reopens to `open`. Task text names NO file paths at all! ---
    let peer_a = t
        .task("t3:peer-a", "yloop", "Peer A holding dispatch.rs")
        .await;
    assert_eq!(t.claim("t3:peer-a", &peer_a).await.0, 200);
    let peer_a_lease = t
        .ok(
            "POST",
            "/v1/leases",
            Some("t3:peer-a"),
            Some(json!({
                "agent": "t3:peer-a",
                "task": peer_a,
                "repo": REPO,
                "globs": ["crates/board-server/src/ops/dispatch.rs"],
                "ttl_secs": 3600
            })),
        )
        .await;
    let peer_a_lease_id = peer_a_lease["leases"][0]["id"].as_i64().unwrap();

    let yielder_a = t
        .task_with(
            WORKER,
            json!({
                "board": "yloop",
                "title": "Opaque scheduler task without paths",
                "body": "Investigate admission ordering",
                "priority": "p1",
                "rank": 1
            }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &yielder_a).await.0, 200);
    let own_lease = t
        .ok(
            "POST",
            "/v1/leases",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "task": yielder_a,
                "repo": REPO,
                "globs": ["crates/board-server/src/ops/dispatch.rs"]
            })),
        )
        .await;
    assert_eq!(own_lease["conflicts"].as_array().unwrap().len(), 1);
    let own_lease_id = own_lease["leases"][0]["id"].as_i64().unwrap();
    // Explicitly delete own lease before reopening (previously erased the conflict from prior_globs!).
    t.ok(
        "DELETE",
        &format!("/v1/leases/{own_lease_id}"),
        Some(WORKER),
        None,
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &yielder_a, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    let claim_body = || {
        json!({
            "device": "mac-yield-loop",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        })
    };

    // Must be suppressed immediately with Trail Rule `lease_overlap` hold in `scheduler_holds`.
    let (s1, r1) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s1, 200, "{r1}");
    assert!(r1["claimed"].as_array().unwrap().is_empty(), "{r1}");
    assert_eq!(r1["holds_summary"][0]["reason"], "lease_overlap", "{r1}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds \
             WHERE task_id = '{yielder_a}' AND reason = 'lease_overlap' \
               AND detail LIKE '%suppressed after lease-overlap yield%'"
        )),
        1,
        "yield suppression must record a Trail Rule scheduler_holds row"
    );

    // Even 35 minutes later (past heuristic 30m age-out), while peer_a's exact lease is still live
    // (keep peer-a live), yielder_a must NOT re-spawn into a yield loop!
    t.advance(TimeDelta::minutes(35));
    t.ok(
        "POST",
        "/v1/agents/t3:peer-a/state",
        Some("t3:peer-a"),
        Some(json!({ "state": "running" })),
    )
    .await;
    let (s2, r2) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s2, 200, "{r2}");
    assert!(
        r2["claimed"].as_array().unwrap().is_empty(),
        "post-yield suppression must not age out while the exact conflicting lease is active: {r2}"
    );

    // Releasing peer_a's conflicting lease immediately unblocks yielder_a!
    t.ok(
        "DELETE",
        &format!("/v1/leases/{peer_a_lease_id}"),
        Some("t3:peer-a"),
        None,
    )
    .await;
    let (s3, r3) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s3, 200, "{r3}");
    assert_eq!(r3["claimed"][0]["task_id"], yielder_a);

    // --- Case B: Worker inspects `board leases`, writes a lease-yield note naming the peer task
    //     WITHOUT creating a lease, and releases back to `open`. Unblocks immediately on expiry! ---
    let peer_b = t
        .task("t3:peer-b", "yloop", "Peer B holding daemon.rs")
        .await;
    assert_eq!(t.claim("t3:peer-b", &peer_b).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:peer-b"),
        Some(json!({
            "agent": "t3:peer-b",
            "task": peer_b,
            "repo": REPO,
            "globs": ["crates/board/src/daemon.rs"],
            "ttl_secs": 300
        })),
    )
    .await;

    let yielder_b = t
        .task_with(
            WORKER,
            json!({
                "board": "yloop",
                "title": "Opaque daemon task without paths",
                "body": "Fix polling behavior",
                "priority": "p2"
            }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &yielder_b).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{yielder_b}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": format!("Yielding back to open: earlier lease held by {peer_b} overlaps our target file.")
        })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{yielder_b}/release"),
        Some(WORKER),
        Some(json!({ "agent": WORKER })),
    )
    .await;

    let (s4, r4) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s4, 200, "{r4}");
    assert!(
        r4["claimed"].as_array().unwrap().is_empty(),
        "lease-yield note naming active peer task must suppress re-dispatch: {r4}"
    );
    assert_eq!(r4["holds_summary"][0]["reason"], "lease_overlap", "{r4}");

    // Advance past peer_b's 300s lease TTL -> lease expires -> yielder_b dispatches immediately!
    t.advance(TimeDelta::seconds(305));
    let (s5, r5) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s5, 200, "{r5}");
    assert_eq!(r5["claimed"][0]["task_id"], yielder_b);
}

#[tokio::test]
async fn cross_repo_lease_yield_suppression_and_zero_commit_worker_cooldown() {
    let t = T::new();
    let tok = create_device(&t, "mac-cross-yield").await;
    let primary_repo = "github.com/example/primary";
    let secondary_repo = "github.com/example/secondary";
    t.register(WORKER, Some(primary_repo), None).await;
    t.register(DISPATCH_MAC, Some(primary_repo), None).await;
    t.register("t3:peer-secondary", Some(secondary_repo), None)
        .await;
    autopilot_board(&t, "xrepo", &[primary_repo, secondary_repo], 4).await;

    let claim_body = || {
        json!({
            "device": "mac-cross-yield",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [primary_repo, secondary_repo],
            "supported_kinds": ["worker"],
            "max_claims": 2
        })
    };

    // --- Case 1: Cross-repo lease yield via lease-yield note.
    //     Board primary repo is `primary`, peer holds a lease on `secondary/src/main.rs`,
    //     and yielding task inherits `cand.repo = primary` (derived conflict_keys on
    //     primary repo cannot see `secondary` lease). ---
    let peer_secondary = t
        .task_with(
            "t3:peer-secondary",
            json!({
                "board": "xrepo",
                "repo": secondary_repo,
                "title": "Peer editing secondary/src/main.rs"
            }),
        )
        .await;
    assert_eq!(t.claim("t3:peer-secondary", &peer_secondary).await.0, 200);
    let peer_lease = t
        .ok(
            "POST",
            "/v1/leases",
            Some("t3:peer-secondary"),
            Some(json!({
                "agent": "t3:peer-secondary",
                "task": peer_secondary,
                "repo": secondary_repo,
                "globs": ["src/main.rs"],
                "ttl_secs": 3600
            })),
        )
        .await;
    let peer_lease_id = peer_lease["leases"][0]["id"].as_i64().unwrap();

    let yielder_note = t
        .task_with(
            WORKER,
            json!({
                "board": "xrepo",
                "repo": primary_repo,
                "title": "Edit src/main.rs",
                "body": "Update CLI in src/main.rs",
                "priority": "p1",
                "rank": 1
            }),
        )
        .await;

    // Initial dispatch succeeds because derived conflict_keys are on primary_repo.
    let (s0, r0) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s0, 200, "{r0}");
    assert_eq!(r0["claimed"][0]["task_id"], yielder_note);
    let run0_id = r0["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    let (sr, rv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run0_id}"),
        None,
        Some(json!({ "state": "running", "agent_id": WORKER })),
    )
    .await;
    assert_eq!(sr, 200, "{rv}");

    // Worker claims task, sees cross-repo lease on `secondary`, writes yield note naming peer_secondary,
    // returns task to open, and managed run finishes cleanly with zero commits.
    assert_eq!(t.claim(WORKER, &yielder_note).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{yielder_note}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": format!("Returning to open: earlier lease #{peer_lease_id} held by {peer_secondary} on {secondary_repo} src/main.rs.")
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &yielder_note, json!({ "status": "open" }))
            .await
            .0,
        200
    );
    let (su, sv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run0_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(su, 200, "{sv}");

    // 14 seconds later (tight-loop window): MUST be suppressed across repos!
    t.advance(TimeDelta::seconds(14));
    let (s1, r1) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s1, 200, "{r1}");
    assert!(
        r1["claimed"].as_array().unwrap().is_empty(),
        "cross-repo lease yield must suppress re-dispatch while peer lease is active: {r1}"
    );
    assert_eq!(r1["holds_summary"][0]["reason"], "lease_overlap", "{r1}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds \
             WHERE task_id = '{yielder_note}' AND reason = 'lease_overlap' \
               AND detail LIKE '%suppressed after lease-overlap yield%' \
               AND detail LIKE '%on {secondary_repo}%'"
        )),
        1,
        "cross-repo yield suppression must record a Trail Rule scheduler_holds row naming the lease repo"
    );

    // Even 35 minutes later, while peer_secondary's lease remains live, must NOT age out.
    t.advance(TimeDelta::minutes(35));
    t.ok(
        "POST",
        "/v1/agents/t3:peer-secondary/state",
        Some("t3:peer-secondary"),
        Some(json!({ "state": "running" })),
    )
    .await;
    let (s2, r2) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s2, 200, "{r2}");
    assert!(
        r2["claimed"].as_array().unwrap().is_empty(),
        "cross-repo post-yield suppression must not age out while peer lease is active: {r2}"
    );

    // Releasing peer_secondary's cross-repo lease immediately unblocks yielder_note!
    t.ok(
        "DELETE",
        &format!("/v1/leases/{peer_lease_id}"),
        Some("t3:peer-secondary"),
        None,
    )
    .await;
    let (s3, r3) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s3, 200, "{r3}");
    assert_eq!(r3["claimed"][0]["task_id"], yielder_note);
    // Complete yielder_note so it stays out of subsequent cases.
    let run1_id = r3["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &yielder_note).await.0, 200);
    assert_eq!(t.done(WORKER, &yielder_note, check(0)).await.0, 200);
    let (su, sv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run1_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(su, 200, "{sv}");

    // --- Case 2: Cross-repo conflict via `lease_created.conflict_lease_ids` (no yield note). ---
    let peer_lease2 = t
        .ok(
            "POST",
            "/v1/leases",
            Some("t3:peer-secondary"),
            Some(json!({
                "agent": "t3:peer-secondary",
                "task": peer_secondary,
                "repo": secondary_repo,
                "globs": ["src/lib.rs"],
                "ttl_secs": 300
            })),
        )
        .await;
    let _peer_lease2_id = peer_lease2["leases"][0]["id"].as_i64().unwrap();

    let yielder_conflict_id = t
        .task_with(
            WORKER,
            json!({
                "board": "xrepo",
                "title": "Opaque cross-repo task",
                "body": "Work on secondary repo without naming paths"
            }),
        )
        .await;
    assert_eq!(t.claim(WORKER, &yielder_conflict_id).await.0, 200);
    let own_lease = t
        .ok(
            "POST",
            "/v1/leases",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "task": yielder_conflict_id,
                "repo": secondary_repo,
                "globs": ["src/lib.rs"]
            })),
        )
        .await;
    assert_eq!(own_lease["conflicts"].as_array().unwrap().len(), 1);
    let own_lease_id = own_lease["leases"][0]["id"].as_i64().unwrap();
    t.ok(
        "DELETE",
        &format!("/v1/leases/{own_lease_id}"),
        Some(WORKER),
        None,
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &yielder_conflict_id, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    let (s4, r4) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s4, 200, "{r4}");
    assert!(
        r4["claimed"].as_array().unwrap().is_empty(),
        "cross-repo conflict_lease_ids must suppress re-dispatch without a yield note: {r4}"
    );
    assert_eq!(r4["holds_summary"][0]["reason"], "lease_overlap", "{r4}");

    // Expire peer_lease2 (300s TTL) -> unblocks immediately!
    t.advance(TimeDelta::seconds(305));
    let (s5, r5) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s5, 200, "{r5}");
    assert_eq!(r5["claimed"][0]["task_id"], yielder_conflict_id);
    let run2_id = r5["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &yielder_conflict_id).await.0, 200);
    assert_eq!(t.done(WORKER, &yielder_conflict_id, check(0)).await.0, 200);
    let (su, sv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run2_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(su, 200, "{sv}");

    // --- Case 3: Fallback short cooldown when a managed worker returns to `open` cleanly with
    //     zero commits WITHOUT naming any lease ID or peer task ID. ---
    let yielder_unstructured = t
        .task_with(
            WORKER,
            json!({
                "board": "xrepo",
                "title": "Unstructured zero-commit yield",
                "body": "Task yielded without naming a lease"
            }),
        )
        .await;
    let (s6, r6) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s6, 200, "{r6}");
    assert_eq!(r6["claimed"][0]["task_id"], yielder_unstructured);
    let run3_id = r6["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );

    assert_eq!(t.claim(WORKER, &yielder_unstructured).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{yielder_unstructured}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Stopping for now: another worker is already editing the target file."
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &yielder_unstructured, json!({ "status": "open" }))
            .await
            .0,
        200
    );
    let (su, sv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run3_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(su, 200, "{sv}");

    // 14 seconds later: MUST be held in zero-commit cooldown with Trail Rule record!
    t.advance(TimeDelta::seconds(14));
    let (s7, r7) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s7, 200, "{r7}");
    assert!(
        r7["claimed"].as_array().unwrap().is_empty(),
        "zero-commit clean yield must not re-dispatch within seconds: {r7}"
    );
    assert_eq!(r7["holds_summary"][0]["reason"], "lease_overlap", "{r7}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds \
             WHERE task_id = '{yielder_unstructured}' AND reason = 'lease_overlap' \
               AND detail LIKE '%cooling down after zero-commit worker yield%'"
        )),
        1,
        "zero-commit yield cooldown must record a Trail Rule scheduler_holds row"
    );

    // Advance past the 180s cooldown (14s + 170s = 184s): dispatches cleanly!
    t.advance(TimeDelta::seconds(170));
    let (s8, r8) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s8, 200, "{r8}");
    assert_eq!(r8["claimed"][0]["task_id"], yielder_unstructured);
    let run4_id = r8["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run4_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );

    // --- Case 4: Negative controls — PR rework and orphaned runs do NOT engage cooldown. ---
    // 4a: Worker opens a draft PR and returns `doing -> open` with `state = succeeded` -> no cooldown.
    assert_eq!(t.claim(WORKER, &yielder_unstructured).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{yielder_unstructured}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "Opened draft PR https://github.com/example/primary/pull/777"
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &yielder_unstructured, json!({ "status": "open" }))
            .await
            .0,
        200
    );
    let (su, sv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run4_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(su, 200, "{sv}");

    let (s9, r9) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s9, 200, "{r9}");
    assert_eq!(
        r9["claimed"][0]["task_id"], yielder_unstructured,
        "worker that opened a PR before reopening must not be delayed by zero-commit cooldown: {r9}"
    );
    let run5_id = r9["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run5_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &yielder_unstructured).await.0, 200);
    assert_eq!(t.done(WORKER, &yielder_unstructured, check(0)).await.0, 200);
    let (su, sv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run5_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(su, 200, "{sv}");

    // 4b: Orphaned managed worker run after `doing -> open` does NOT engage cooldown.
    let yielder_orphaned = t
        .task_with(
            WORKER,
            json!({
                "board": "xrepo",
                "title": "Orphaned worker task",
                "body": "Interrupted by daemon restart"
            }),
        )
        .await;
    let (s10, r10) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s10, 200, "{r10}");
    assert_eq!(r10["claimed"][0]["task_id"], yielder_orphaned);
    let run6_id = r10["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run6_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &yielder_orphaned).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &yielder_orphaned, json!({ "status": "open" }))
            .await
            .0,
        200
    );
    let (su, sv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run6_id}"),
        None,
        Some(json!({ "state": "orphaned" })),
    )
    .await;
    assert_eq!(su, 200, "{sv}");

    let (s11, r11) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s11, 200, "{r11}");
    assert_eq!(
        r11["claimed"][0]["task_id"], yielder_orphaned,
        "orphaned run must recover immediately without zero-commit yield cooldown: {r11}"
    );
    let run7_id = r11["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run7_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &yielder_orphaned).await.0, 200);
    assert_eq!(t.done(WORKER, &yielder_orphaned, check(0)).await.0, 200);
    let (su, sv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run7_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(su, 200, "{sv}");

    // 4c: Managed worker exits cleanly without claiming `doing`, and daemon writes the
    //     empty-worktree `worker stopped without commits` note -> engages cooldown!
    let yielder_unclaimed = t
        .task_with(
            WORKER,
            json!({
                "board": "xrepo",
                "title": "Unclaimed zero-commit worker exit",
                "body": "Worker exits cleanly without claiming"
            }),
        )
        .await;
    let (s12, r12) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s12, 200, "{r12}");
    assert_eq!(r12["claimed"][0]["task_id"], yielder_unclaimed);
    let run8_id = r12["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run8_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER })),
        )
        .await
        .0,
        200
    );
    let (su, sv) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{run8_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(su, 200, "{sv}");
    t.ok(
        "POST",
        &format!("/v1/tasks/{yielder_unclaimed}/notes"),
        Some(DISPATCH_MAC),
        Some(json!({
            "agent": DISPATCH_MAC,
            "kind": "note",
            "text": format!("removed empty worker worktree and deleted local branch task/{yielder_unclaimed} (worker stopped without commits)")
        })),
    )
    .await;

    t.advance(TimeDelta::seconds(10));
    let (s13, r13) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s13, 200, "{r13}");
    assert!(
        r13["claimed"].as_array().unwrap().is_empty(),
        "unclaimed worker with empty-worktree zero-commit note must cool down: {r13}"
    );
    assert_eq!(r13["holds_summary"][0]["reason"], "lease_overlap", "{r13}");

    t.advance(TimeDelta::seconds(175));
    let (s14, r14) = claim_as(&t, &tok, claim_body()).await;
    assert_eq!(s14, 200, "{r14}");
    assert_eq!(r14["claimed"][0]["task_id"], yielder_unclaimed);
}

#[tokio::test]
async fn non_t3_llm_runners_dispatch_replay_and_pathology_use_capability_classification() {
    let t = T::new();
    let pi_tok = create_device(&t, "mac-pi").await;
    let oc_tok = create_device(&t, "mac-opencode").await;
    let herder_tok = create_device(&t, "mac-herder").await;
    let custom_tok = create_device(&t, "mac-custom").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "non-t3", &[REPO], 4).await;

    // 1. Known non-T3 LLM harnesses (`pi`, `opencode`, `herder`) dispatch cleanly without
    //    advertising `acp` or `t3`.
    for (label, tok, device, runner) in [
        ("Pi task", &pi_tok, "mac-pi", "pi"),
        ("OpenCode task", &oc_tok, "mac-opencode", "opencode"),
        ("Herder task", &herder_tok, "mac-herder", "herder"),
    ] {
        let tid = t.task(WORKER, "non-t3", label).await;
        let (s, resp) = claim_as(
            &t,
            tok,
            json!({
                "device": device,
                "free_units": 6,
                "runners": ["deterministic", runner],
                "capabilities": ["git:cloneable"],
                "repos": [REPO],
            }),
        )
        .await;
        assert_eq!(s, 200, "{runner}: {resp}");
        assert_eq!(
            resp["claimed"].as_array().unwrap().len(),
            1,
            "{runner}: {resp}"
        );
        assert_eq!(resp["claimed"][0]["task_id"], tid);
        assert_eq!(resp["claimed"][0]["run"]["runner"], runner);
    }

    // 2. Unknown custom runner is NOT classified as LLM unless it advertises
    //    `runner:<name>:llm` in capabilities.
    let custom_tid = t.task(WORKER, "non-t3", "Custom LLM harness task").await;
    let (s, held) = claim_as(
        &t,
        &custom_tok,
        json!({
            "device": "mac-custom",
            "free_units": 6,
            "runners": ["custom-llm", "deterministic"],
            "capabilities": [],
            "repos": [REPO],
        }),
    )
    .await;
    assert_eq!(s, 200, "{held}");
    assert!(
        held["claimed"].as_array().unwrap().is_empty(),
        "untagged custom runner must not claim LLM runs: {held}"
    );
    assert_eq!(held["holds_summary"][0]["reason"], "runner", "{held}");

    let (s, claimed) = claim_as(
        &t,
        &custom_tok,
        json!({
            "device": "mac-custom",
            "free_units": 6,
            "runners": ["custom-llm", "deterministic"],
            "capabilities": ["runner:custom-llm:llm"],
            "repos": [REPO],
        }),
    )
    .await;
    assert_eq!(s, 200, "{claimed}");
    assert_eq!(claimed["claimed"].as_array().unwrap().len(), 1, "{claimed}");
    assert_eq!(claimed["claimed"][0]["task_id"], custom_tid);
    assert_eq!(claimed["claimed"][0]["run"]["runner"], "custom-llm");

    // 3. Pathology unschedulable detection recognizes non-T3 LLM runners (`pi`) on online
    //    devices as schedulable, while a device with only an untagged custom runner is not.
    autopilot_board(&t, "path-pi", &[REPO], 2).await;
    let _pi_ready = t.task(WORKER, "path-pi", "Ready on pi-only fleet").await;
    // Heartbeat `mac-pi` with `["pi", "deterministic"]` and make sure it stays online.
    let (s, v) = send_as(
        &t,
        &pi_tok,
        "PUT",
        "/v1/devices/mac-pi/heartbeat",
        None,
        Some(json!({
            "runners": ["pi", "deterministic"],
            "repos": [REPO],
            "capacity": { "weight_units": 6, "max_runs": 4 }
        })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    t.advance(TimeDelta::minutes(35));
    // Re-heartbeat `mac-pi` so it stays online after advancing past unschedulable_after_secs.
    let (s, v) = send_as(
        &t,
        &pi_tok,
        "PUT",
        "/v1/devices/mac-pi/heartbeat",
        None,
        Some(json!({
            "runners": ["pi", "deterministic"],
            "repos": [REPO],
            "capacity": { "weight_units": 6, "max_runs": 4 }
        })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let summary = t
        .state
        .write(crate::ops::pathology::sweep_pathologies)
        .await
        .unwrap();
    assert!(
        summary.filed.is_empty(),
        "online pi device must satisfy worker task runner check in pathology: {summary:?}"
    );

    // 4. Offline replay recognizes `pi` and capability-tagged `custom-llm` devices as eligible
    //    for LLM work.
    let report = t
        .state
        .read(|cx| {
            crate::ops::replay::replay_schedule_on_conn(
                cx.db,
                crate::ops::replay::ReplayOptions {
                    days: 1,
                    since: None,
                    until: cx.now,
                    candidate: None,
                },
            )
        })
        .await
        .unwrap();
    assert!(
        report.baseline.tasks_scheduled > 0,
        "replay must simulate runs on non-T3 LLM runners: {report:?}"
    );
}

#[tokio::test]
async fn dispatch_claim_defers_device_targeted_after_merge_review_while_device_offline_or_stale() {
    let t = T::new();
    const DOTS_REPO: &str = "github.com/example/dotfiles";
    t.register(WORKER, Some(DOTS_REPO), None).await;
    t.register(REVIEWER, Some(DOTS_REPO), None).await;
    t.register(DISPATCH_MAC, Some(DOTS_REPO), None).await;
    autopilot_board(&t, "dots", &[DOTS_REPO], 4).await;

    let server_tok = create_device(&t, "board-server").await;
    let pro_tok = create_device(&t, "laptop-pro").await;
    let air_tok = create_device(&t, "laptop-air").await;

    let hb_body = |sleepable: bool| {
        json!({
            "role": "runner",
            "sleepable": sleepable,
            "os": "linux",
            "arch": "x86_64",
            "capacity": { "weight_units": 8 },
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:linux"],
            "repos": [DOTS_REPO],
            "protocol_features": ["v1-json", "dispatch-claim-v1"]
        })
    };
    let send_hb = |tok: &str, name: &str, sleepable: bool| {
        let t_ref = &t;
        let tok = tok.to_owned();
        let path = format!("/v1/devices/{name}/heartbeat");
        let body = hb_body(sleepable);
        async move {
            let (s, v) = send_as(t_ref, &tok, "PUT", &path, None, Some(body)).await;
            assert_eq!(s, 200, "{v}");
        }
    };

    // Pro heartbeats once, then goes stale/asleep (past 90s stale threshold).
    send_hb(&pro_tok, "laptop-pro", true).await;
    t.advance(TimeDelta::seconds(120));
    // Air never heartbeats yet -> Offline.
    // board-server heartbeats now -> Online!
    send_hb(&server_tok, "board-server", false).await;

    let mk_after_merge_task = |title: &str, pass_note: &str, pr_num: u32| {
        let t_ref = &t;
        let title = title.to_owned();
        let pass_note = pass_note.to_owned();
        async move {
            let tid = make_reviewed_task(t_ref, "dots", &title, Some(&pass_note)).await;
            let detail = t_ref
                .ok("GET", &format!("/v1/tasks/{tid}"), None, None)
                .await;
            let pass_id = detail["notes"]
                .as_array()
                .unwrap()
                .iter()
                .rev()
                .find(|n| n["kind"] == "decision")
                .unwrap()["id"]
                .as_i64()
                .unwrap();
            // Mark PR as already merged so after-merge review is ready.
            t_ref
                .ok(
                    "POST",
                    &format!("/v1/tasks/{tid}/notes"),
                    Some(DISPATCH_MAC),
                    Some(json!({
                        "agent": DISPATCH_MAC,
                        "kind": "note",
                        "text": format!(
                            "note: merged; waiting for after-merge checks. PR: https://{DOTS_REPO}/pull/{pr_num} (pass #{pass_id}) base: main merge_commit: abc123def456"
                        )
                    })),
                )
                .await;
            tid
        }
    };

    let t_pro = mk_after_merge_task(
        "Reload LaunchAgent on Pro",
        "review: pass. LGTM.\ncheck: true => 0\nafter merge: reload LaunchAgent on Pro\npr: https://github.com/example/dotfiles/pull/101",
        101,
    )
    .await;
    let t_both = mk_after_merge_task(
        "Reload LaunchAgent on Pro and Air",
        "review: pass. LGTM.\ncheck: true => 0\nafter merge: verify LaunchAgent on laptop-pro and Air\npr: https://github.com/example/dotfiles/pull/102",
        102,
    )
    .await;
    let t_generic = mk_after_merge_task(
        "Verify service health",
        "review: pass. LGTM.\ncheck: true => 0\nafter merge: verify /healthz returns 200\npr: https://github.com/example/dotfiles/pull/103",
        103,
    )
    .await;

    let claim_review = |dev: &str| {
        json!({
            "device": dev,
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:linux"],
            "repos": [DOTS_REPO],
            "supported_kinds": ["review"],
            "max_claims": 2
        })
    };

    // 1. While Pro is stale/asleep and Air is offline, board-server claims ONLY the generic after-merge
    //    task (`t_generic`); both device-targeted tasks (`t_pro`, `t_both`) are deferred with
    //    a `requires` hold naming the offline/asleep devices.
    let (s1, r1) = claim_as(&t, &server_tok, claim_review("board-server")).await;
    assert_eq!(s1, 200, "{r1}");
    let claimed1 = r1["claimed"].as_array().unwrap();
    assert_eq!(claimed1.len(), 1, "only generic task should claim: {r1}");
    assert_eq!(claimed1[0]["tasks"], json!([t_generic]));
    let holds1 = r1["holds_summary"].as_array().unwrap();
    assert!(
        holds1.iter().any(|h| {
            h["reason"] == "requires"
                && h["detail"]
                    .as_str()
                    .is_some_and(|d| d.contains("laptop-pro"))
        }),
        "expected requires hold naming offline/asleep Pro: {r1}"
    );
    // Finish t_generic's review run so the repo deploy lock is free.
    let r_gen_id = claimed1[0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &server_tok,
            "PATCH",
            &format!("/v1/runs/{r_gen_id}"),
            None,
            Some(json!({ "state": "cancelled", "reason": "done" })),
        )
        .await
        .0,
        200
    );
    let gen_ver = t
        .ok("GET", &format!("/v1/tasks/{t_generic}"), None, None)
        .await["task"]["version"]
        .as_i64()
        .unwrap();
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_generic}/done"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "version": gen_ver, "summary": "verified", "evidence": check(0) })),
    )
    .await;

    // 2. With only t_pro and t_both remaining, board-server claims NOTHING while Pro & Air are offline.
    let (s2, r2) = claim_as(&t, &server_tok, claim_review("board-server")).await;
    assert_eq!(s2, 200, "{r2}");
    assert!(
        r2["claimed"].as_array().unwrap().is_empty(),
        "offline/asleep targeted devices must defer both tasks: {r2}"
    );

    // 3. Pro wakes up (heartbeat -> Online): t_pro claims immediately, while t_both STILL waits
    //    because Air is still offline!
    send_hb(&pro_tok, "laptop-pro", true).await;
    let (s3, r3) = claim_as(&t, &server_tok, claim_review("board-server")).await;
    assert_eq!(s3, 200, "{r3}");
    let claimed3 = r3["claimed"].as_array().unwrap();
    assert_eq!(
        claimed3.len(),
        1,
        "t_pro should claim once Pro is online: {r3}"
    );
    assert_eq!(claimed3[0]["tasks"], json!([t_pro]));
    let r_pro_id = claimed3[0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &server_tok,
            "PATCH",
            &format!("/v1/runs/{r_pro_id}"),
            None,
            Some(json!({ "state": "cancelled", "reason": "done" })),
        )
        .await
        .0,
        200
    );
    let pro_ver = t.ok("GET", &format!("/v1/tasks/{t_pro}"), None, None).await["task"]["version"]
        .as_i64()
        .unwrap();
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_pro}/done"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "version": pro_ver, "summary": "verified on Pro", "evidence": check(0) })),
    )
    .await;

    let (s3b, r3b) = claim_as(&t, &server_tok, claim_review("board-server")).await;
    assert_eq!(s3b, 200, "{r3b}");
    assert!(
        r3b["claimed"].as_array().unwrap().is_empty(),
        "t_both must still defer while laptop-air is offline: {r3b}"
    );

    // 4. Air wakes up (heartbeat -> Online): now both Pro and Air are online, so t_both claims!
    send_hb(&air_tok, "laptop-air", true).await;
    let (s4, r4) = claim_as(&t, &server_tok, claim_review("board-server")).await;
    assert_eq!(s4, 200, "{r4}");
    let claimed4 = r4["claimed"].as_array().unwrap();
    assert_eq!(
        claimed4.len(),
        1,
        "t_both should claim once Air is online: {r4}"
    );
    assert_eq!(claimed4[0]["tasks"], json!([t_both]));
}

#[tokio::test]
async fn dispatch_claim_honors_review_deferral_cooldown_and_clears_on_expiry_or_activity() {
    let t = T::new();
    const CI_REPO: &str = "github.com/example/ci-gate";
    t.register(WORKER, Some(CI_REPO), None).await;
    autopilot_board(&t, "cigate", &[CI_REPO], 4).await;

    let tok = create_device(&t, "mac-ci").await;
    let (hs, hv) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-ci/heartbeat",
        None,
        Some(json!({
            "role": "runner",
            "os": "macos",
            "arch": "aarch64",
            "capacity": { "weight_units": 8 },
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [CI_REPO],
            "protocol_features": ["v1-json", "dispatch-claim-v1"]
        })),
    )
    .await;
    assert_eq!(hs, 200, "{hv}");

    let t1 = make_reviewed_task(&t, "cigate", "Pending CI task", None).await;
    let t2 = make_reviewed_task(&t, "cigate", "Green CI sibling", None).await;

    let claim_review = || {
        json!({
            "device": "mac-ci",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [CI_REPO],
            "supported_kinds": ["review"],
            "max_claims": 1
        })
    };

    // 1. Claim t1 and cancel with `review_ci_pending` (60s poll cooldown).
    let (s1, r1) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s1, 200, "{r1}");
    assert_eq!(r1["claimed"][0]["task_id"], t1);
    let run1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    let wait_until = (t.state.now() + TimeDelta::minutes(15)).to_rfc3339();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({
                "state": "cancelled",
                "reason": "deferring LLM review while PR checks are pending",
                "outcome": {
                    "status": "review_ci_pending",
                    "defer_secs": 60,
                    "wait_until": wait_until,
                    "skipped_llm": true
                }
            })),
        )
        .await
        .0,
        200
    );

    // 2. Immediately claiming again skips t1 (in 60s cooldown) and claims sibling t2!
    let (s2, r2) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s2, 200, "{r2}");
    assert_eq!(
        r2["claimed"][0]["task_id"], t2,
        "sibling review task must not be starved while t1 waits on pending CI: {r2}"
    );
    let run2 = r2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run2}"),
            None,
            Some(json!({ "state": "cancelled", "reason": "test cleanup" })),
        )
        .await
        .0,
        200
    );
    let t2_ver = t.ok("GET", &format!("/v1/tasks/{t2}"), None, None).await["task"]["version"]
        .as_i64()
        .unwrap();
    t.ok(
        "POST",
        &format!("/v1/tasks/{t2}/done"),
        Some(WORKER),
        Some(
            json!({ "agent": WORKER, "version": t2_ver, "summary": "done", "evidence": check(0) }),
        ),
    )
    .await;

    // 3. At +59s, t1 is still in cooldown; at +60s, t1 becomes claimable again.
    t.advance(TimeDelta::seconds(59));
    let (s3, r3) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s3, 200, "{r3}");
    assert!(
        r3["claimed"].as_array().unwrap().is_empty(),
        "t1 must remain in deferral cooldown at +59s: {r3}"
    );
    t.advance(TimeDelta::seconds(1));
    let (s4, r4) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s4, 200, "{r4}");
    assert_eq!(r4["claimed"][0]["task_id"], t1);
    let run3 = r4["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    // 4. Cancel with `review_branch_updated` (60s cooldown), then post a newer note on t1 ->
    //    activity clears the deferral cooldown immediately without waiting 60s.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run3}"),
            None,
            Some(json!({
                "state": "cancelled",
                "reason": "updated behind PR branch; waiting for fresh checks",
                "outcome": {
                    "status": "review_branch_updated",
                    "defer_secs": 60,
                    "skipped_llm": true
                }
            })),
        )
        .await
        .0,
        200
    );
    let (s5, r5) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s5, 200, "{r5}");
    assert!(r5["claimed"].as_array().unwrap().is_empty());

    t.ok(
        "POST",
        &format!("/v1/tasks/{t1}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pushed follow-up fix"
        })),
    )
    .await;
    let (s6, r6) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s6, 200, "{r6}");
    assert_eq!(
        r6["claimed"][0]["task_id"], t1,
        "new note on t1 must clear review deferral cooldown immediately: {r6}"
    );
}

#[tokio::test]
async fn dispatch_claim_review_deferral_cooldown_ignores_pre_cancel_activity_and_clears_on_post_cancel_activity()
 {
    let t = T::new();
    const CI_REPO: &str = "github.com/example/ci-gate-seq";
    t.register(WORKER, Some(CI_REPO), None).await;
    autopilot_board(&t, "ciseq", &[CI_REPO], 4).await;

    let tok = create_device(&t, "mac-ciseq").await;
    let (hs, hv) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-ciseq/heartbeat",
        None,
        Some(json!({
            "role": "runner",
            "os": "macos",
            "arch": "aarch64",
            "capacity": { "weight_units": 8 },
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [CI_REPO],
            "protocol_features": ["v1-json", "dispatch-claim-v1"]
        })),
    )
    .await;
    assert_eq!(hs, 200, "{hv}");

    let t1 = make_reviewed_task(&t, "ciseq", "Pre-cancel activity task", None).await;
    let claim_review = || {
        json!({
            "device": "mac-ciseq",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [CI_REPO],
            "supported_kinds": ["review"],
            "max_claims": 1
        })
    };

    // 1. Claim the review run (emits `run_created`), then record a task note WHILE the run is
    //    still leased (e.g., a sibling lease-overlap note while `gh pr view` is in flight),
    //    then cancel the run with `review_ci_pending` (emits `run_cancelled` at a higher seq).
    let (s1, r1) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s1, 200, "{r1}");
    assert_eq!(r1["claimed"][0]["task_id"], t1);
    let run1 = r1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();

    t.ok(
        "POST",
        &format!("/v1/tasks/{t1}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "sibling lease-overlap note posted while pre-review run was leased"
        })),
    )
    .await;

    let wait_until = (t.state.now() + TimeDelta::minutes(15)).to_rfc3339();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run1}"),
            None,
            Some(json!({
                "state": "cancelled",
                "reason": "deferring LLM review while PR checks are pending",
                "outcome": {
                    "status": "review_ci_pending",
                    "defer_secs": 60,
                    "wait_until": wait_until,
                    "skipped_llm": true
                }
            })),
        )
        .await
        .0,
        200
    );

    // 2. The note recorded BEFORE `run_cancelled` must NOT clear the deferral cooldown
    //    immediately or at +59s.
    let (s2, r2) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s2, 200, "{r2}");
    assert!(
        r2["claimed"].as_array().unwrap().is_empty(),
        "activity between run_created and run_cancelled must not bypass review deferral cooldown: {r2}"
    );
    t.advance(TimeDelta::seconds(59));
    let (s3, r3) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s3, 200, "{r3}");
    assert!(
        r3["claimed"].as_array().unwrap().is_empty(),
        "cooldown must still hold at +59s despite pre-cancel note: {r3}"
    );

    // 3. A note posted AFTER `run_cancelled` has seq > run_cancelled seq and clears cooldown
    //    immediately!
    t.ok(
        "POST",
        &format!("/v1/tasks/{t1}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "new commit pushed after deferral"
        })),
    )
    .await;
    let (s4, r4) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s4, 200, "{r4}");
    assert_eq!(
        r4["claimed"][0]["task_id"], t1,
        "post-cancel activity must still clear review deferral cooldown immediately: {r4}"
    );
}

#[tokio::test]
async fn dispatch_claim_review_deferral_adaptive_backoff_escalates_and_clamps_to_wait_until() {
    let t = T::new();
    const CI_REPO: &str = "github.com/example/ci-backoff";
    t.register(WORKER, Some(CI_REPO), None).await;
    autopilot_board(&t, "cibackoff", &[CI_REPO], 4).await;

    let tok = create_device(&t, "mac-cibackoff").await;
    let (hs, hv) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-cibackoff/heartbeat",
        None,
        Some(json!({
            "role": "runner",
            "os": "macos",
            "arch": "aarch64",
            "capacity": { "weight_units": 8 },
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [CI_REPO],
            "protocol_features": ["v1-json", "dispatch-claim-v1"]
        })),
    )
    .await;
    assert_eq!(hs, 200, "{hv}");

    let t1 = make_reviewed_task(&t, "cibackoff", "Long CI task", None).await;
    let claim_review = || {
        json!({
            "device": "mac-cibackoff",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [CI_REPO],
            "supported_kinds": ["review"],
            "max_claims": 1
        })
    };

    const HEAD_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let far_wait_until = (t.state.now() + TimeDelta::minutes(30)).to_rfc3339();

    // Consecutive $0 `review_ci_pending` deferrals on the same `(task_id, head_oid)` must
    // escalate 60s -> 120s -> 180s -> 300s and stay capped at 300s on subsequent deferrals.
    for (step_idx, expected_secs) in [60_i64, 120, 180, 300, 300].into_iter().enumerate() {
        let (s, r) = claim_as(&t, &tok, claim_review()).await;
        assert_eq!(s, 200, "step {step_idx}: {r}");
        assert_eq!(
            r["claimed"][0]["task_id"], t1,
            "step {step_idx} should claim t1: {r}"
        );
        let run_id = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                None,
                Some(json!({
                    "state": "cancelled",
                    "reason": "deferring LLM review while PR checks are pending",
                    "outcome": {
                        "status": "review_ci_pending",
                        "head_oid": HEAD_A,
                        "defer_secs": 60,
                        "wait_until": far_wait_until,
                        "skipped_llm": true
                    }
                })),
            )
            .await
            .0,
            200
        );

        t.advance(TimeDelta::seconds(expected_secs - 1));
        let (sc, rc) = claim_as(&t, &tok, claim_review()).await;
        assert_eq!(sc, 200, "{rc}");
        assert!(
            rc["claimed"].as_array().unwrap().is_empty(),
            "step {step_idx} must stay in {expected_secs}s cooldown at +{}s: {rc}",
            expected_secs - 1
        );
        t.advance(TimeDelta::seconds(1));
    }

    // Even at the 300s backoff cap, cooldown must clamp to `wait_until` so the CI-wait cap
    // is never overshot.
    let (s_cap, r_cap) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s_cap, 200, "{r_cap}");
    assert_eq!(r_cap["claimed"][0]["task_id"], t1);
    let run_cap = r_cap["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let tight_wait_until = (t.state.now() + TimeDelta::seconds(45)).to_rfc3339();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_cap}"),
            None,
            Some(json!({
                "state": "cancelled",
                "reason": "deferring LLM review near CI wait cap",
                "outcome": {
                    "status": "review_ci_pending",
                    "head_oid": HEAD_A,
                    "defer_secs": 45,
                    "wait_until": tight_wait_until,
                    "skipped_llm": true
                }
            })),
        )
        .await
        .0,
        200
    );

    t.advance(TimeDelta::seconds(44));
    let (s44, r44) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s44, 200, "{r44}");
    assert!(
        r44["claimed"].as_array().unwrap().is_empty(),
        "must stay in cooldown at +44s before wait_until: {r44}"
    );
    t.advance(TimeDelta::seconds(1));
    let (s45, r45) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(s45, 200, "{r45}");
    assert_eq!(
        r45["claimed"][0]["task_id"], t1,
        "wait_until must clamp 300s backoff and release at +45s: {r45}"
    );
}

#[tokio::test]
async fn dispatch_claim_review_deferral_backoff_resets_on_head_note_mutation_and_ignores_rank() {
    let t = T::new();
    const CI_REPO: &str = "github.com/example/ci-backoff-reset";
    t.register(WORKER, Some(CI_REPO), None).await;
    autopilot_board(&t, "cireset", &[CI_REPO], 4).await;

    let tok = create_device(&t, "mac-cireset").await;
    let (hs, hv) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-cireset/heartbeat",
        None,
        Some(json!({
            "role": "runner",
            "os": "macos",
            "arch": "aarch64",
            "capacity": { "weight_units": 8 },
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [CI_REPO],
            "protocol_features": ["v1-json", "dispatch-claim-v1"]
        })),
    )
    .await;
    assert_eq!(hs, 200, "{hv}");

    let t1 = make_reviewed_task(&t, "cireset", "Reset backoff task", None).await;
    let claim_review = || {
        json!({
            "device": "mac-cireset",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [CI_REPO],
            "supported_kinds": ["review"],
            "max_claims": 1
        })
    };

    const HEAD_A: &str = "1111111111111111111111111111111111111111";
    const HEAD_B: &str = "2222222222222222222222222222222222222222";
    let wait_until = (t.state.now() + TimeDelta::minutes(30)).to_rfc3339();

    let defer_once = |head_oid: &'static str, defer_secs: i64| {
        let tok = tok.clone();
        let wait_until = wait_until.clone();
        let t1 = t1.clone();
        let t_ref = &t;
        async move {
            let (s, r) = claim_as(t_ref, &tok, claim_review()).await;
            assert_eq!(s, 200, "{r}");
            assert_eq!(
                r["claimed"][0]["task_id"], t1,
                "expected claim for {t1}: {r}"
            );
            let run_id = r["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
            assert_eq!(
                send_as(
                    t_ref,
                    &tok,
                    "PATCH",
                    &format!("/v1/runs/{run_id}"),
                    None,
                    Some(json!({
                        "state": "cancelled",
                        "reason": "deferring LLM review while PR checks are pending",
                        "outcome": {
                            "status": "review_ci_pending",
                            "head_oid": head_oid,
                            "defer_secs": defer_secs,
                            "wait_until": wait_until,
                            "skipped_llm": true
                        }
                    })),
                )
                .await
                .0,
                200
            );
            run_id
        }
    };

    // 1. Build a 2-run streak on HEAD_A (60s -> 120s), then perform a pure `rank` update.
    //    Rank-only updates must NOT clear the 120s cooldown or reset the streak.
    defer_once(HEAD_A, 60).await;
    t.advance(TimeDelta::seconds(60));
    defer_once(HEAD_A, 60).await;

    let t1_ver = t.ok("GET", &format!("/v1/tasks/{t1}"), None, None).await["task"]["version"]
        .as_i64()
        .unwrap();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{t1}"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "version": t1_ver, "rank": 2 })),
    )
    .await;
    t.advance(TimeDelta::seconds(119));
    let (sr1, rr1) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(sr1, 200, "{rr1}");
    assert!(
        rr1["claimed"].as_array().unwrap().is_empty(),
        "pure rank shift must not clear or shorten 120s deferral cooldown: {rr1}"
    );
    t.advance(TimeDelta::seconds(1));

    // 3rd deferral on HEAD_A escalates to 180s (streak survived the pure rank shift).
    defer_once(HEAD_A, 60).await;
    t.advance(TimeDelta::seconds(179));
    let (sr2, rr2) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(sr2, 200, "{rr2}");
    assert!(
        rr2["claimed"].as_array().unwrap().is_empty(),
        "streak must escalate to 180s across pure rank shift: {rr2}"
    );
    t.advance(TimeDelta::seconds(1));

    // 2. Changed `head_oid` (HEAD_A -> HEAD_B) resets the streak back to 60s.
    defer_once(HEAD_B, 60).await;
    t.advance(TimeDelta::seconds(59));
    let (sh1, rh1) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(sh1, 200, "{rh1}");
    assert!(rh1["claimed"].as_array().unwrap().is_empty());
    t.advance(TimeDelta::seconds(1));

    // 2nd deferral on HEAD_B escalates to 120s.
    defer_once(HEAD_B, 60).await;
    t.advance(TimeDelta::seconds(60));
    let (sh2, rh2) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(sh2, 200, "{rh2}");
    assert!(
        rh2["claimed"].as_array().unwrap().is_empty(),
        "2nd deferral on HEAD_B must hold at +60s (120s cooldown): {rh2}"
    );

    // 3. A newer note clears the 120s cooldown immediately AND resets the streak back to 60s
    //    even if the next deferral still reports HEAD_B.
    t.ok(
        "POST",
        &format!("/v1/tasks/{t1}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "retriggered CI workflow"
        })),
    )
    .await;
    defer_once(HEAD_B, 60).await;
    t.advance(TimeDelta::seconds(59));
    let (sn1, rn1) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(sn1, 200, "{rn1}");
    assert!(rn1["claimed"].as_array().unwrap().is_empty());
    t.advance(TimeDelta::seconds(1));

    // Escalate back to streak 2 (120s), then apply a non-rank task mutation (title update).
    defer_once(HEAD_B, 60).await;
    t.advance(TimeDelta::seconds(30));
    let t1_ver2 = t.ok("GET", &format!("/v1/tasks/{t1}"), None, None).await["task"]["version"]
        .as_i64()
        .unwrap();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{t1}"),
        Some(WORKER),
        Some(
            json!({ "agent": WORKER, "version": t1_ver2, "title": "Reset backoff task (edited)" }),
        ),
    )
    .await;

    // 4. Non-rank task mutation clears cooldown immediately AND resets streak back to 60s
    //    (also verify a higher `defer_secs` hint floors the 60s ladder step).
    defer_once(HEAD_B, 90).await;
    t.advance(TimeDelta::seconds(89));
    let (sm1, rm1) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(sm1, 200, "{rm1}");
    assert!(
        rm1["claimed"].as_array().unwrap().is_empty(),
        "defer_secs=90 must floor the reset 60s step: {rm1}"
    );
    t.advance(TimeDelta::seconds(1));
    let (sm2, rm2) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(sm2, 200, "{rm2}");
    assert_eq!(
        rm2["claimed"][0]["task_id"], t1,
        "reset streak with defer_secs=90 must release at +90s (not 180s): {rm2}"
    );

    // 5. A non-deferral terminal review run (`noop`) breaks any prior streak back to 60s.
    let noop_run = rm2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{noop_run}"),
            None,
            Some(json!({
                "state": "cancelled",
                "reason": "non-deferral cancellation",
                "outcome": { "status": "noop", "skipped_llm": true }
            })),
        )
        .await
        .0,
        200
    );
    defer_once(HEAD_B, 60).await;
    t.advance(TimeDelta::seconds(59));
    let (sf1, rf1) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(sf1, 200, "{rf1}");
    assert!(rf1["claimed"].as_array().unwrap().is_empty());
    t.advance(TimeDelta::seconds(1));
    let (sf2, rf2) = claim_as(&t, &tok, claim_review()).await;
    assert_eq!(sf2, 200, "{rf2}");
    assert_eq!(
        rf2["claimed"][0]["task_id"], t1,
        "non-deferral review run must break streak back to 60s: {rf2}"
    );
}

#[tokio::test]
async fn coalesced_merge_adaptive_backoff_bounds_long_ci_and_24h_stall_with_lease_headroom() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    let reviewer = "antigravity:judge";
    t.register(WORKER, Some(REPO), None).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(reviewer),
            Some(json!({
                "id": reviewer,
                "runtime": "antigravity",
                "device": "mac-pro",
                "role": "coordinator",
                "repo": REPO,
                "branch": "main",
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "longwait", &[REPO], 2).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PUT",
            "/v1/devices/mac-pro/heartbeat",
            None,
            Some(json!({
                "os": "macos",
                "arch": "arm64",
                "capacity": { "weight_units": 12, "mem_gib": 32, "cpu_cores": 10 },
                "free_units": 12,
                "capabilities": ["os:macos"],
                "runners": ["t3", "acp", "deterministic"],
                "repos": [REPO],
            })),
        )
        .await
        .0,
        200
    );

    let make_passed_task = |title: &str| {
        let t = &t;
        let tok = &tok;
        let title = title.to_owned();
        async move {
            let tid = t.task(WORKER, "longwait", &title).await;
            t.claim(WORKER, &tid).await;
            assert_eq!(
                t.patch(WORKER, &tid, json!({ "status": "review" })).await.0,
                200
            );
            let (s, run) = send_as(
                t,
                tok,
                "POST",
                "/v1/runs",
                None,
                Some(json!({
                    "task_id": tid,
                    "board": "longwait",
                    "kind": "review",
                    "origin": "managed",
                    "device": "mac-pro",
                    "runner": "acp",
                    "agent_id": reviewer,
                })),
            )
            .await;
            assert_eq!(s, 200, "{run}");
            let rid = run["id"].as_str().unwrap();
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "running" })),
                )
                .await
                .0,
                200
            );
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "POST",
                    &format!("/v1/tasks/{tid}/notes"),
                    Some(reviewer),
                    Some(json!({
                        "agent": reviewer,
                        "kind": "decision",
                        "text": "review: pass. Clean.\npr: https://github.com/o/r/pull/10",
                    })),
                )
                .await
                .0,
                200
            );
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "succeeded" })),
                )
                .await
                .0,
                200
            );
            tid
        }
    };

    let fail_tid = make_passed_task("Checks failed backoff").await;

    let claim_merge = || {
        json!({
            "device": "mac-pro",
            "free_units": 4,
            "runners": ["deterministic"],
            "capabilities": ["os:macos"],
            "repos": [REPO],
            "supported_kinds": ["merge"],
            "max_claims": 1,
        })
    };

    // 1. Verify `checks failed` keeps the 300s floor on poll_count=1 and backs off to 600s
    //    on poll_count=4, then close fail_tid before the 24h simulation.
    let (s, cf) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{cf}");
    assert_eq!(cf["claimed"][0]["task_id"], fail_tid);
    let fail_run = cf["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    let fail_first_at = t.state.now().to_rfc3339();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{fail_run}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{fail_run}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "checks failed on bbb222: rust",
                    "pr_head_sha": "bbb222",
                    "poll_count": 1,
                    "first_deferred_at": fail_first_at
                }
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(299));
    assert!(
        claim_as(&t, &tok, claim_merge()).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "checks-failed poll_count=1 must keep 300s floor at +299s"
    );
    t.advance(TimeDelta::seconds(1));
    let (s, cf2) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{cf2}");
    assert_eq!(cf2["claimed"][0]["run"]["id"], fail_run);
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{fail_run}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{fail_run}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "checks failed on bbb222: rust",
                    "pr_head_sha": "bbb222",
                    "poll_count": 4,
                    "first_deferred_at": fail_first_at
                }
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(599));
    assert!(
        claim_as(&t, &tok, claim_merge()).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "checks-failed poll_count=4 must back off to 600s (held at +599s)"
    );
    t.advance(TimeDelta::seconds(1));
    let (s, cf3) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{cf3}");
    assert_eq!(cf3["claimed"][0]["run"]["id"], fail_run);
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{fail_run}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{fail_run}"),
            None,
            Some(json!({ "state": "succeeded", "outcome": { "status": "merged_and_done" } })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.done(WORKER, &fail_tid, check(0)).await.0.as_u16(), 200);

    // 2. Walk main_tid through the full generic deferred backoff schedule across 24 hours:
    //    1m -> 3m -> 5m -> 10m -> 15m -> 15m -> 30m -> 30m -> 60m -> 120m (cap).
    let main_tid = make_passed_task("Long CI / shared-PR wait").await;
    let (s, c1) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c1}");
    assert_eq!(c1["claimed"][0]["task_id"], main_tid);
    let main_run = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    let expected_secs: [i64; 10] = [60, 180, 300, 600, 900, 900, 1800, 1800, 3600, 7200];
    let first_at = t.state.now().to_rfc3339();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{main_run}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{main_run}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": {
                    "status": "deferred",
                    "reason": "checks still pending",
                    "pr_head_sha": "aaa111",
                    "poll_count": 1,
                    "first_deferred_at": first_at
                }
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(59));
    assert!(
        claim_as(&t, &tok, claim_merge()).await.1["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "poll_count=1 must stay in 60s cooldown at +59s"
    );
    t.advance(TimeDelta::seconds(1));

    let mut elapsed_secs: i64 = 60;
    let mut polls_at_30m = 0u64;
    let mut polls_at_330m = 0u64;
    let mut total_polls: u64 = 1;

    while elapsed_secs < 24 * 3600 {
        let (s, c) = claim_as(&t, &tok, claim_merge()).await;
        assert_eq!(s, 200, "{c}");
        assert_eq!(c["claimed"][0]["task_id"], main_tid, "{c}");
        assert_eq!(
            c["claimed"][0]["run"]["id"], main_run,
            "every poll over 24h must reuse the single coalesced waiting_external run"
        );
        total_polls += 1;
        if elapsed_secs <= 30 * 60 {
            polls_at_30m = total_polls;
        }
        if elapsed_secs <= 330 * 60 {
            polls_at_330m = total_polls;
        }

        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{main_run}"),
                None,
                Some(json!({ "state": "running" })),
            )
            .await
            .0,
            200
        );
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{main_run}"),
                None,
                Some(json!({
                    "state": "waiting_external",
                    "outcome": {
                        "status": "deferred",
                        "reason": "checks still pending",
                        "pr_head_sha": "aaa111",
                        "poll_count": total_polls,
                        "first_deferred_at": first_at
                    }
                })),
            )
            .await
            .0,
            200
        );

        let idx = usize::try_from(total_polls - 1)
            .unwrap()
            .min(expected_secs.len() - 1);
        let step_secs = expected_secs[idx];
        // Advance to cooldown - 1s and run sweep_runs(): the run must STILL be waiting_external
        // (dynamic wait lease exceeds cooldown by 15m) and NOT yet re-claimable!
        t.advance(TimeDelta::seconds(step_secs - 1));
        t.sweep_runs();
        let parked = t
            .ok("GET", &format!("/v1/runs/{main_run}"), None, None)
            .await;
        assert_eq!(
            parked["state"], "waiting_external",
            "sweep_runs must NOT orphan long-backoff merge run during {step_secs}s cooldown (poll {total_polls}): {parked}"
        );
        let (sc, empty) = claim_as(&t, &tok, claim_merge()).await;
        assert_eq!(sc, 200, "{empty}");
        assert!(
            empty["claimed"].as_array().unwrap().is_empty(),
            "poll_count={total_polls} must stay in {step_secs}s cooldown at -1s: {empty}"
        );

        t.advance(TimeDelta::seconds(1));
        elapsed_secs += step_secs;
    }

    assert!(
        polls_at_30m <= 6,
        "30m CI wait must stay <= 6 polls, got {polls_at_30m}"
    );
    assert!(
        polls_at_330m <= 11,
        "5.5h hold must stay below WARN (12), got {polls_at_330m}"
    );
    assert!(
        total_polls < 24,
        "full 24h stall must stay strictly below RED threshold (24), got {total_polls}"
    );

    // If all runners vanish past cooldown (120m) + 15m grace, sweep_runs still orphans cleanly.
    t.advance(TimeDelta::minutes(16));
    t.sweep_runs();
    let orphaned = t
        .ok("GET", &format!("/v1/runs/{main_run}"), None, None)
        .await;
    assert_eq!(
        orphaned["state"], "orphaned",
        "wait lease past cooldown+15m grace must still orphan stuck run: {orphaned}"
    );
}

#[tokio::test]
async fn active_serialized_merge_head_backs_off_adaptively_during_long_ci_wait() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    let reviewer = "antigravity:judge";
    t.register(WORKER, Some(REPO), None).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(reviewer),
            Some(json!({
                "id": reviewer,
                "runtime": "antigravity",
                "device": "mac-pro",
                "role": "coordinator",
                "repo": REPO,
                "branch": "main",
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "longhead", &[REPO], 2).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PUT",
            "/v1/devices/mac-pro/heartbeat",
            None,
            Some(json!({
                "os": "macos",
                "arch": "arm64",
                "capacity": { "weight_units": 12, "mem_gib": 32, "cpu_cores": 10 },
                "free_units": 12,
                "capabilities": ["os:macos"],
                "runners": ["t3", "acp", "deterministic"],
                "repos": [REPO],
            })),
        )
        .await
        .0,
        200
    );

    let make_passed_task = |title: &str| {
        let t = &t;
        let tok = &tok;
        let title = title.to_owned();
        async move {
            let tid = t.task(WORKER, "longhead", &title).await;
            t.claim(WORKER, &tid).await;
            assert_eq!(
                t.patch(WORKER, &tid, json!({ "status": "review" })).await.0,
                200
            );
            let (s, run) = send_as(
                t,
                tok,
                "POST",
                "/v1/runs",
                None,
                Some(json!({
                    "task_id": tid,
                    "board": "longhead",
                    "kind": "review",
                    "origin": "managed",
                    "device": "mac-pro",
                    "runner": "acp",
                    "agent_id": reviewer,
                })),
            )
            .await;
            assert_eq!(s, 200, "{run}");
            let rid = run["id"].as_str().unwrap();
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "running" })),
                )
                .await
                .0,
                200
            );
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "POST",
                    &format!("/v1/tasks/{tid}/notes"),
                    Some(reviewer),
                    Some(json!({
                        "agent": reviewer,
                        "kind": "decision",
                        "text": "review: pass. Clean.\npr: https://github.com/o/r/pull/10",
                    })),
                )
                .await
                .0,
                200
            );
            assert_eq!(
                send_as(
                    t,
                    tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": "succeeded" })),
                )
                .await
                .0,
                200
            );
            tid
        }
    };

    let t1 = make_passed_task("Active head long CI").await;
    let t2 = make_passed_task("Queued sibling PR").await;

    let claim_merge = || {
        json!({
            "device": "mac-pro",
            "free_units": 4,
            "runners": ["deterministic"],
            "capabilities": ["os:macos"],
            "repos": [REPO],
            "supported_kinds": ["merge"],
            "max_claims": 1,
        })
    };

    let (s, c1) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s, 200, "{c1}");
    let head_tid = c1["claimed"][0]["task_id"].as_str().unwrap().to_owned();
    assert!(head_tid == t1 || head_tid == t2);
    let r1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    let first_at = t.state.now().to_rfc3339();

    // Active serialized head with sibling waiting behind it:
    // polls 1..=3 stay fast at 60s, then back off 120s -> 180s -> 300s -> 600s,
    // keeping a 25-30m CI run at <= 9 polls (well below WARN 12 / RED 24).
    let expected_head_secs: [i64; 7] = [60, 60, 60, 120, 180, 300, 600];
    let mut elapsed_secs: i64 = 0;
    let mut poll_count: u64 = 0;

    for (idx, &wait_secs) in expected_head_secs.iter().enumerate() {
        poll_count += 1;
        if idx > 0 {
            let (sc, c_next) = claim_as(&t, &tok, claim_merge()).await;
            assert_eq!(sc, 200, "{c_next}");
            assert_eq!(
                c_next["claimed"][0]["task_id"], head_tid,
                "active head must reclaim at poll {poll_count} after {wait_secs}s: {c_next}"
            );
            assert_eq!(c_next["claimed"][0]["run"]["id"], r1);
        }
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{r1}"),
                None,
                Some(json!({ "state": "running" })),
            )
            .await
            .0,
            200
        );
        let reason = if poll_count == 1 {
            "updated PR branch from base; waiting for checks"
        } else {
            "checks still pending"
        };
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{r1}"),
                None,
                Some(json!({
                    "state": "waiting_external",
                    "outcome": {
                        "status": "deferred",
                        "reason": reason,
                        "branch_updated": true,
                        "pr_head_sha": "aaa111",
                        "poll_count": poll_count,
                        "first_deferred_at": first_at
                    }
                })),
            )
            .await
            .0,
            200
        );

        // At wait_secs - 1s: active head stays in cooldown AND sibling remains serialized.
        t.advance(TimeDelta::seconds(wait_secs - 1));
        assert!(
            claim_as(&t, &tok, claim_merge()).await.1["claimed"]
                .as_array()
                .unwrap()
                .is_empty(),
            "active head poll_count={poll_count} must hold cooldown and siblings at {}s",
            wait_secs - 1
        );
        t.advance(TimeDelta::seconds(1));
        elapsed_secs += wait_secs;
    }

    // After 7 polls we are at 60+60+60+120+180+300+600 = 1380s (23 minutes < 25m safety valve)!
    assert_eq!(elapsed_secs, 1380);
    // Poll #8 at 23m still wakes head_tid while inside the 25m serialization window.
    let (s8, c8) = claim_as(&t, &tok, claim_merge()).await;
    assert_eq!(s8, 200, "{c8}");
    assert_eq!(c8["claimed"][0]["task_id"], head_tid);
    assert_eq!(c8["claimed"][0]["run"]["id"], r1);
    assert!(
        poll_count < 10,
        "23-30m active-head CI wait must stay well below WARN (12) and RED (24)"
    );
}

#[tokio::test]
async fn merge_dispatch_is_gated_while_review_run_or_legacy_review_judge_is_active() {
    let t = T::new();
    let tok = create_device(&t, "mac-gate").await;
    const DISPATCH: &str = "dispatch:mac-gate";
    const LEGACY_REVIEWER_A: &str = "t3:legacy-review-a";
    const LEGACY_REVIEWER_B: &str = "t3:legacy-review-b";

    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(LEGACY_REVIEWER_A, Some(REPO), None).await;
    t.register(LEGACY_REVIEWER_B, Some(REPO), None).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(DISPATCH),
            Some(json!({
                "id": DISPATCH,
                "device": "mac-gate",
                "runtime": "claude",
                "role": "coordinator",
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "gate", &[REPO], 4).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/boards/gate/coordinator",
            Some(DISPATCH),
            Some(json!({ "device": "mac-gate", "agent": DISPATCH })),
        )
        .await
        .0,
        200
    );

    let claim_review = json!({
        "device": "mac-gate",
        "free_units": 4,
        "runners": ["acp", "deterministic"],
        "capabilities": ["git:cloneable", "deploy:upgrade-conf"],
        "repos": [REPO],
        "supported_kinds": ["review"],
        "max_claims": 1,
    });
    let claim_merge = json!({
        "device": "mac-gate",
        "free_units": 4,
        "runners": ["acp", "deterministic"],
        "capabilities": ["git:cloneable", "deploy:upgrade-conf"],
        "repos": [REPO],
        "supported_kinds": ["merge"],
        "max_claims": 1,
    });

    // 1. Pre-merge Merge must NOT dispatch while the managed Review run that posted
    //    `review: pass` is still active (`running`), and must dispatch immediately once
    //    that Review run reaches a terminal state (`succeeded`).
    let t_pre = t.task(WORKER, "gate", "Pre-merge review race").await;
    assert_eq!(t.claim(WORKER, &t_pre).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_pre}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "PR: https://github.com/example/repo/pull/901",
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &t_pre, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "ended" })),
    )
    .await;

    let (s, rev_claim) = claim_as(&t, &tok, claim_review.clone()).await;
    assert_eq!(s, 200, "{rev_claim}");
    assert_eq!(rev_claim["claimed"][0]["run"]["kind"], "review");
    assert_eq!(rev_claim["claimed"][0]["task_id"], t_pre);
    let rev_run_id = rev_claim["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rev_run_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_pre}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "review: pass. Looks good.\npr: https://github.com/example/repo/pull/901",
        })),
    )
    .await;
    assert!(
        t.standing_review_pass(&t_pre).is_some(),
        "pass note should stand while review run is finishing"
    );

    let (s, m_while_rev) = claim_as(&t, &tok, claim_merge.clone()).await;
    assert_eq!(s, 200, "{m_while_rev}");
    assert!(
        m_while_rev["claimed"].as_array().unwrap().is_empty(),
        "pre-merge Merge must be withheld while RunKind::Review is active: {m_while_rev}"
    );

    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rev_run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    let (s, m_after_rev) = claim_as(&t, &tok, claim_merge.clone()).await;
    assert_eq!(s, 200, "{m_after_rev}");
    assert_eq!(m_after_rev["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(m_after_rev["claimed"][0]["run"]["kind"], "merge");
    assert_eq!(m_after_rev["claimed"][0]["task_id"], t_pre);
    let m_pre_id = m_after_rev["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_pre_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_pre_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let ver_pre = t.get_task(&t_pre).await["version"].clone();
    let (s, done_pre) = send_as(
        &t,
        &tok,
        "POST",
        &format!("/v1/tasks/{t_pre}/done"),
        Some(DISPATCH),
        Some(json!({ "agent": DISPATCH, "version": ver_pre, "take": true, "evidence": [{ "kind": "check", "value": "cargo test", "exit_code": 0 }] })),
    )
    .await;
    assert_eq!(s, 200, "{done_pre}");

    // 2. Pre-merge Merge must also be withheld while a legacy `JudgeKind::Review` lease
    //    is active on the task, and dispatch once that legacy judge ends.
    let t_legacy = t.task(WORKER, "gate", "Legacy judge review race").await;
    assert_eq!(t.claim(WORKER, &t_legacy).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &t_legacy, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/boards/gate/judges",
            Some(DISPATCH),
            Some(json!({
                "agent": LEGACY_REVIEWER_A,
                "kind": "review",
                "tasks": [t_legacy],
            })),
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_legacy}/notes"),
        Some(LEGACY_REVIEWER_A),
        Some(json!({
            "agent": LEGACY_REVIEWER_A,
            "kind": "decision",
            "text": "review: pass. Legacy pass.\npr: https://github.com/example/repo/pull/902",
        })),
    )
    .await;

    let (s, m_while_legacy) = claim_as(&t, &tok, claim_merge.clone()).await;
    assert_eq!(s, 200, "{m_while_legacy}");
    assert!(
        m_while_legacy["claimed"].as_array().unwrap().is_empty(),
        "pre-merge Merge must be withheld while legacy JudgeKind::Review is active: {m_while_legacy}"
    );

    t.ok(
        "POST",
        &format!("/v1/agents/{LEGACY_REVIEWER_A}/state"),
        Some(LEGACY_REVIEWER_A),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;

    let (s, m_after_legacy) = claim_as(&t, &tok, claim_merge.clone()).await;
    assert_eq!(s, 200, "{m_after_legacy}");
    assert_eq!(m_after_legacy["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(m_after_legacy["claimed"][0]["run"]["kind"], "merge");
    assert_eq!(m_after_legacy["claimed"][0]["task_id"], t_legacy);
    let m_leg_id = m_after_legacy["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_leg_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_leg_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, done_leg) = t
        .done(
            WORKER,
            &t_legacy,
            json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{done_leg}");

    // 3. Deterministic after-merge deploy (`RunKind::Merge`, `is_after_merge = true`) must
    //    likewise be withheld while a managed `RunKind::Review` run or legacy
    //    `JudgeKind::Review` lease is active on the task, and dispatch once both are terminal.
    let t_det = make_reviewed_task(
        &t,
        "gate",
        "After-merge deterministic deploy race",
        Some(
            "review: pass. Clean diff.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/903",
        ),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{t_det}/notes"),
            Some(DISPATCH),
            Some(json!({
                "agent": DISPATCH,
                "kind": "note",
                "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/903\ncommit: 0123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes",
            })),
        )
        .await
        .0,
        200
    );

    let (s, active_rev) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "gate",
            "task_id": t_det,
            "kind": "review",
            "device": "mac-gate",
            "runner": "acp",
            "state": "running",
            "agent_id": REVIEWER,
            "title": format!("review {t_det}"),
            "cost_units": 2,
        })),
    )
    .await;
    assert_eq!(s, 200, "{active_rev}");
    let active_rev_id = active_rev["id"].as_str().unwrap().to_owned();

    let (s, det_while_rev) = claim_as(&t, &tok, claim_merge.clone()).await;
    assert_eq!(s, 200, "{det_while_rev}");
    assert!(
        det_while_rev["claimed"].as_array().unwrap().is_empty(),
        "deterministic after-merge Merge must be withheld while RunKind::Review is active: {det_while_rev}"
    );

    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{active_rev_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/boards/gate/judges",
            Some(DISPATCH),
            Some(json!({
                "agent": LEGACY_REVIEWER_B,
                "kind": "review",
                "tasks": [t_det],
            })),
        )
        .await
        .0,
        200
    );

    let (s, det_while_legacy) = claim_as(&t, &tok, claim_merge.clone()).await;
    assert_eq!(s, 200, "{det_while_legacy}");
    assert!(
        det_while_legacy["claimed"].as_array().unwrap().is_empty(),
        "deterministic after-merge Merge must be withheld while legacy JudgeKind::Review is active: {det_while_legacy}"
    );

    t.ok(
        "POST",
        &format!("/v1/agents/{LEGACY_REVIEWER_B}/state"),
        Some(LEGACY_REVIEWER_B),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;

    let (s, det_after_rev) = claim_as(&t, &tok, claim_merge).await;
    assert_eq!(s, 200, "{det_after_rev}");
    assert_eq!(det_after_rev["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(det_after_rev["claimed"][0]["run"]["kind"], "merge");
    assert_eq!(
        det_after_rev["claimed"][0]["run"]["runner"],
        "deterministic"
    );
    assert_eq!(det_after_rev["claimed"][0]["task_id"], t_det);
    assert!(
        det_after_rev["claimed"][0]["run"]["title"]
            .as_str()
            .unwrap()
            .starts_with("after-merge-deploy "),
        "expected deterministic after-merge deploy candidate: {det_after_rev}"
    );
}

#[tokio::test]
async fn revalidate_merge_rejects_stale_candidate_when_review_starts_concurrently() {
    use board_proto::{DispatchClaimRequest, RunKind};

    let t = T::new();
    let tok = create_device(&t, "runner-merge").await;
    const DISPATCH: &str = "dispatch:runner-merge";
    const LEGACY_REVIEWER: &str = "t3:legacy-revalidate";

    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(LEGACY_REVIEWER, Some(REPO), None).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(DISPATCH),
            Some(json!({
                "id": DISPATCH,
                "device": "runner-merge",
                "runtime": "claude",
                "role": "coordinator",
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "reval", &[REPO], 4).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/boards/reval/coordinator",
            Some(DISPATCH),
            Some(json!({ "device": "runner-merge", "agent": DISPATCH })),
        )
        .await
        .0,
        200
    );

    let make_merge_req = || {
        crate::ops::dispatch::validate_claim(DispatchClaimRequest {
            device: "runner-merge".parse().unwrap(),
            free_units: 4,
            memory: None,
            runners: vec!["acp".to_owned(), "deterministic".to_owned()],
            capabilities: vec!["git:cloneable".to_owned(), "deploy:upgrade-conf".to_owned()],
            repos: vec![REPO.to_owned()],
            supported_kinds: vec![RunKind::Merge],
            quota_bucket: None,
            max_claims: Some(1),
        })
        .unwrap()
    };

    let db = t.state.db();

    // 1. Pre-merge Merge prepared before a concurrent managed `RunKind::Review` run starts.
    let t_pre = make_reviewed_task(
        &t,
        "reval",
        "Pre-merge concurrent review revalidation",
        Some("review: pass. Clean.\npr: https://github.com/example/repo/pull/910"),
    )
    .await;
    let prep_managed = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();

    let (s, rev_run) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "reval",
            "task_id": t_pre,
            "kind": "review",
            "device": "runner-merge",
            "runner": "acp",
            "state": "running",
            "agent_id": REVIEWER,
            "title": format!("review {t_pre}"),
            "cost_units": 2,
        })),
    )
    .await;
    assert_eq!(s, 200, "{rev_run}");
    let rev_run_id = rev_run["id"].as_str().unwrap().to_owned();

    let res_managed = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_managed),
        )
        .unwrap();
    assert!(
        res_managed.claimed.is_empty(),
        "stale pre-merge Merge candidate must be rejected when RunKind::Review starts concurrently: {res_managed:?}"
    );

    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rev_run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    // 2. Pre-merge Merge prepared before a concurrent legacy `JudgeKind::Review` lease starts.
    let prep_legacy = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();

    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/boards/reval/judges",
            Some(DISPATCH),
            Some(json!({
                "agent": LEGACY_REVIEWER,
                "kind": "review",
                "tasks": [t_pre],
            })),
        )
        .await
        .0,
        200
    );

    let res_legacy = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_legacy),
        )
        .unwrap();
    assert!(
        res_legacy.claimed.is_empty(),
        "stale pre-merge Merge candidate must be rejected when legacy JudgeKind::Review starts concurrently: {res_legacy:?}"
    );

    t.ok(
        "POST",
        &format!("/v1/agents/{LEGACY_REVIEWER}/state"),
        Some(LEGACY_REVIEWER),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;

    // Once the review judge ends, a fresh claim succeeds immediately.
    let prep_ok = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    let res_ok = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_ok),
        )
        .unwrap();
    assert_eq!(res_ok.claimed.len(), 1, "{res_ok:?}");
    assert_eq!(res_ok.claimed[0].run.kind, RunKind::Merge);
    assert_eq!(
        res_ok.claimed[0].task_id.as_ref().map(|id| id.as_str()),
        Some(t_pre.as_str())
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{}", res_ok.claimed[0].run.id),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{}", res_ok.claimed[0].run.id),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let ver_pre = t.get_task(&t_pre).await["version"].clone();
    let (s, done_pre) = send_as(
        &t,
        &tok,
        "POST",
        &format!("/v1/tasks/{t_pre}/done"),
        Some(DISPATCH),
        Some(json!({ "agent": DISPATCH, "version": ver_pre, "take": true, "evidence": [{ "kind": "check", "value": "cargo test", "exit_code": 0 }] })),
    )
    .await;
    assert_eq!(s, 200, "{done_pre}");

    // 3. Deterministic after-merge deploy Merge prepared before a concurrent `RunKind::Review`
    //    starts on the same task must also be rejected during commit_claim revalidation.
    let t_det = make_reviewed_task(
        &t,
        "reval",
        "After-merge concurrent review revalidation",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/911",
        ),
    )
    .await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{t_det}/notes"),
            Some(DISPATCH),
            Some(json!({
                "agent": DISPATCH,
                "kind": "note",
                "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/911\ncommit: 0123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes",
            })),
        )
        .await
        .0,
        200
    );

    let prep_det = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();

    let (s, det_rev) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "reval",
            "task_id": t_det,
            "kind": "review",
            "device": "runner-merge",
            "runner": "acp",
            "state": "running",
            "agent_id": REVIEWER,
            "title": format!("review {t_det}"),
            "cost_units": 2,
        })),
    )
    .await;
    assert_eq!(s, 200, "{det_rev}");
    let det_rev_id = det_rev["id"].as_str().unwrap().to_owned();

    let res_det = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_det),
        )
        .unwrap();
    assert!(
        res_det.claimed.is_empty(),
        "stale deterministic after-merge Merge candidate must be rejected when RunKind::Review starts concurrently: {res_det:?}"
    );

    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{det_rev_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    let prep_det_ok = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    let res_det_ok = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_det_ok),
        )
        .unwrap();
    assert_eq!(res_det_ok.claimed.len(), 1, "{res_det_ok:?}");
    assert_eq!(res_det_ok.claimed[0].run.kind, RunKind::Merge);
    assert!(
        res_det_ok.claimed[0]
            .run
            .title
            .as_deref()
            .is_some_and(|title| title.starts_with("after-merge-deploy ")),
        "expected deterministic after-merge deploy after concurrent Review ends: {res_det_ok:?}"
    );
}

#[tokio::test]
async fn review_dispatch_is_gated_while_merge_run_is_active() {
    let t = T::new();
    let tok = create_device(&t, "mac-rev-gate").await;
    const DISPATCH: &str = "dispatch:mac-rev-gate";

    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(DISPATCH),
            Some(json!({
                "id": DISPATCH,
                "device": "mac-rev-gate",
                "runtime": "claude",
                "role": "coordinator",
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "revgate", &[REPO], 4).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/boards/revgate/coordinator",
            Some(DISPATCH),
            Some(json!({ "device": "mac-rev-gate", "agent": DISPATCH })),
        )
        .await
        .0,
        200
    );

    let claim_review = json!({
        "device": "mac-rev-gate",
        "free_units": 4,
        "runners": ["acp", "deterministic"],
        "capabilities": ["git:cloneable", "deploy:upgrade-conf"],
        "repos": [REPO],
        "supported_kinds": ["review"],
        "max_claims": 1,
    });
    let claim_merge = json!({
        "device": "mac-rev-gate",
        "free_units": 4,
        "runners": ["acp", "deterministic"],
        "capabilities": ["git:cloneable", "deploy:upgrade-conf"],
        "repos": [REPO],
        "supported_kinds": ["merge"],
        "max_claims": 1,
    });

    // 1. Pre-merge Review must NOT dispatch while a deterministic RunKind::Merge run is
    //    still active (`running`) after posting `review: void (re-review).`, and must
    //    dispatch immediately once that Merge run reaches a terminal state (`succeeded`).
    let t_pre = make_reviewed_task(
        &t,
        "revgate",
        "Pre-merge review gated by active Merge",
        Some("review: pass. Clean diff.\npr: https://github.com/example/repo/pull/920"),
    )
    .await;

    let (s, m_claim) = claim_as(&t, &tok, claim_merge.clone()).await;
    assert_eq!(s, 200, "{m_claim}");
    assert_eq!(m_claim["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(m_claim["claimed"][0]["run"]["kind"], "merge");
    assert_eq!(m_claim["claimed"][0]["task_id"], t_pre);
    let m_pre_id = m_claim["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_pre_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );

    // Simulate Merge voiding a stale/unclear pass before the Merge run finishes.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{t_pre}/notes"),
            Some(DISPATCH),
            Some(json!({
                "agent": DISPATCH,
                "kind": "decision",
                "text": "review: void (re-review). Head moved after pass.",
            })),
        )
        .await
        .0,
        200
    );
    assert!(
        t.standing_review_pass(&t_pre).is_none(),
        "void note must clear the standing review pass"
    );

    let (s, r_while_merge) = claim_as(&t, &tok, claim_review.clone()).await;
    assert_eq!(s, 200, "{r_while_merge}");
    assert!(
        r_while_merge["claimed"].as_array().unwrap().is_empty(),
        "pre-merge Review must be withheld while RunKind::Merge is active: {r_while_merge}"
    );

    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_pre_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    let (s, r_after_merge) = claim_as(&t, &tok, claim_review.clone()).await;
    assert_eq!(s, 200, "{r_after_merge}");
    assert_eq!(r_after_merge["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(r_after_merge["claimed"][0]["run"]["kind"], "review");
    assert_eq!(r_after_merge["claimed"][0]["task_id"], t_pre);
    let r_pre_id = r_after_merge["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r_pre_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r_pre_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, done_pre) = t
        .done(
            WORKER,
            &t_pre,
            json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{done_pre}");

    // 2. After-merge LLM Review (custom `after merge:` checks) must NOT dispatch while
    //    the pre-merge `RunKind::Merge` run (which holds `repo:<repo>:merge`, not
    //    `deploy:<task>`) is still active after posting AFTER_MERGE_READY_NOTE, and must
    //    dispatch immediately once that Merge run reaches a terminal state (`succeeded`).
    let t_after = make_reviewed_task(
        &t,
        "revgate",
        "After-merge LLM review gated by active Merge",
        Some(
            "review: pass. Clean diff.\ncheck: cargo test => 0\nafter merge: verify live /healthz returns 200\npr: https://github.com/example/repo/pull/921",
        ),
    )
    .await;

    let (s, m_after_claim) = claim_as(&t, &tok, claim_merge.clone()).await;
    assert_eq!(s, 200, "{m_after_claim}");
    assert_eq!(m_after_claim["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(m_after_claim["claimed"][0]["run"]["kind"], "merge");
    assert_eq!(m_after_claim["claimed"][0]["task_id"], t_after);
    let m_after_id = m_after_claim["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_after_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );

    // Simulate pre-merge Merge posting AFTER_MERGE_READY_NOTE before finishing.
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{t_after}/notes"),
            Some(DISPATCH),
            Some(json!({
                "agent": DISPATCH,
                "kind": "note",
                "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/921\ncommit: 0123456789abcdef0123456789abcdef01234567\nbase: main\nleft: verify live /healthz returns 200",
            })),
        )
        .await
        .0,
        200
    );

    let (s, r_after_while_merge) = claim_as(&t, &tok, claim_review.clone()).await;
    assert_eq!(s, 200, "{r_after_while_merge}");
    assert!(
        r_after_while_merge["claimed"]
            .as_array()
            .unwrap()
            .is_empty(),
        "after-merge LLM Review must be withheld while RunKind::Merge is active: {r_after_while_merge}"
    );

    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_after_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    let (s, r_after_ready) = claim_as(&t, &tok, claim_review.clone()).await;
    assert_eq!(s, 200, "{r_after_ready}");
    assert_eq!(r_after_ready["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(r_after_ready["claimed"][0]["run"]["kind"], "review");
    assert_eq!(r_after_ready["claimed"][0]["task_id"], t_after);
    assert!(
        r_after_ready["claimed"][0]["run"]["title"]
            .as_str()
            .unwrap()
            .starts_with("after-merge "),
        "expected after-merge LLM Review once Merge finishes: {r_after_ready}"
    );
    let r_after_id = r_after_ready["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r_after_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{r_after_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, done_after) = t
        .done(
            WORKER,
            &t_after,
            json!([{ "kind": "check", "value": "curl /healthz", "exit_code": 0 }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{done_after}");

    // 3. A parked `waiting_external` Merge run is NOT active on any host and must NOT block
    //    pre-merge Review when a pass is voided while CI is pending.
    let t_wait = make_reviewed_task(
        &t,
        "revgate",
        "Waiting external merge does not deadlock review",
        Some("review: pass. Clean diff.\npr: https://github.com/example/repo/pull/922"),
    )
    .await;

    let (s, m_wait_claim) = claim_as(&t, &tok, claim_merge).await;
    assert_eq!(s, 200, "{m_wait_claim}");
    let m_wait_id = m_wait_claim["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_wait_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{m_wait_id}"),
            None,
            Some(json!({ "state": "waiting_external" })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            &format!("/v1/tasks/{t_wait}/notes"),
            Some(DISPATCH),
            Some(json!({
                "agent": DISPATCH,
                "kind": "decision",
                "text": "review: void (re-review). PR updated while CI waited.",
            })),
        )
        .await
        .0,
        200
    );

    let (s, r_while_waiting) = claim_as(&t, &tok, claim_review).await;
    assert_eq!(s, 200, "{r_while_waiting}");
    assert_eq!(
        r_while_waiting["claimed"].as_array().unwrap().len(),
        1,
        "waiting_external Merge must not block pre-merge Review: {r_while_waiting}"
    );
    assert_eq!(r_while_waiting["claimed"][0]["run"]["kind"], "review");
    assert_eq!(r_while_waiting["claimed"][0]["task_id"], t_wait);
}

#[tokio::test]
async fn revalidate_review_rejects_stale_candidate_when_merge_starts_concurrently() {
    use board_proto::{DispatchClaimRequest, RunKind};

    let t = T::new();
    let tok = create_device(&t, "runner-review").await;
    const DISPATCH: &str = "dispatch:runner-review";

    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(DISPATCH),
            Some(json!({
                "id": DISPATCH,
                "device": "runner-review",
                "runtime": "claude",
                "role": "coordinator",
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "revreval", &[REPO], 4).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/boards/revreval/coordinator",
            Some(DISPATCH),
            Some(json!({ "device": "runner-review", "agent": DISPATCH })),
        )
        .await
        .0,
        200
    );

    let make_review_req = || {
        crate::ops::dispatch::validate_claim(DispatchClaimRequest {
            device: "runner-review".parse().unwrap(),
            free_units: 4,
            memory: None,
            runners: vec!["acp".to_owned(), "deterministic".to_owned()],
            capabilities: vec!["git:cloneable".to_owned(), "deploy:upgrade-conf".to_owned()],
            repos: vec![REPO.to_owned()],
            supported_kinds: vec![RunKind::Review],
            quota_bucket: None,
            max_claims: Some(1),
        })
        .unwrap()
    };

    let db = t.state.db();

    // 1. Pre-merge Review prepared before a concurrent `RunKind::Merge` run starts on the task.
    let t_pre = t
        .task(
            WORKER,
            "revreval",
            "Pre-merge concurrent merge revalidation",
        )
        .await;
    assert_eq!(t.claim(WORKER, &t_pre).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_pre}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "PR: https://github.com/example/repo/pull/930",
        })),
    )
    .await;
    assert_eq!(
        t.patch(WORKER, &t_pre, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "ended" })),
    )
    .await;

    let prep_pre = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_review_req())
        })
        .unwrap();

    let (s, merge_pre) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "revreval",
            "task_id": t_pre,
            "kind": "merge",
            "device": "runner-review",
            "runner": "deterministic",
            "state": "running",
            "agent_id": DISPATCH,
            "title": format!("merge {t_pre}"),
            "cost_units": 1,
        })),
    )
    .await;
    assert_eq!(s, 200, "{merge_pre}");
    let merge_pre_id = merge_pre["id"].as_str().unwrap().to_owned();

    let res_pre = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_pre),
        )
        .unwrap();
    assert!(
        res_pre.claimed.is_empty(),
        "stale pre-merge Review candidate must be rejected when RunKind::Merge starts concurrently: {res_pre:?}"
    );

    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{merge_pre_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    let prep_pre_ok = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_review_req())
        })
        .unwrap();
    let res_pre_ok = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_pre_ok),
        )
        .unwrap();
    assert_eq!(res_pre_ok.claimed.len(), 1, "{res_pre_ok:?}");
    assert_eq!(res_pre_ok.claimed[0].run.kind, RunKind::Review);
    assert_eq!(
        res_pre_ok.claimed[0].task_id.as_ref().map(|id| id.as_str()),
        Some(t_pre.as_str())
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{}", res_pre_ok.claimed[0].run.id),
            None,
            Some(json!({ "state": "running", "agent_id": REVIEWER })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{}", res_pre_ok.claimed[0].run.id),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );
    let (s, done_pre) = t
        .done(
            WORKER,
            &t_pre,
            json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{done_pre}");

    // 2. Multi-task after-merge LLM Review train prepared before a concurrent `RunKind::Merge`
    //    starts on the second task in `cand.tasks` must be rejected during commit_claim
    //    revalidation (`for tid in &cand.tasks`).
    let t_after_1 = make_reviewed_task(
        &t,
        "revreval",
        "After-merge train task 1",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: verify endpoint A returns 200\npr: https://github.com/example/repo/pull/931",
        ),
    )
    .await;
    let t_after_2 = make_reviewed_task(
        &t,
        "revreval",
        "After-merge train task 2",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: verify endpoint B returns 200\npr: https://github.com/example/repo/pull/932",
        ),
    )
    .await;
    for (tid, pr_num, endpoint) in [
        (&t_after_1, 931, "endpoint A"),
        (&t_after_2, 932, "endpoint B"),
    ] {
        assert_eq!(
            send_as(
                &t,
                &tok,
                "POST",
                &format!("/v1/tasks/{tid}/notes"),
                Some(DISPATCH),
                Some(json!({
                    "agent": DISPATCH,
                    "kind": "note",
                    "text": format!(
                        "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/example/repo/pull/{pr_num}\ncommit: 0123456789abcdef0123456789abcdef01234567\nbase: main\nleft: verify {endpoint} returns 200"
                    ),
                })),
            )
            .await
            .0,
            200
        );
    }

    let prep_after = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_review_req())
        })
        .unwrap();

    // Start an active RunKind::Merge on the second task in the train (not the primary task_id).
    let (s, merge_after_2) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "revreval",
            "task_id": t_after_2,
            "kind": "merge",
            "device": "runner-review",
            "runner": "deterministic",
            "state": "running",
            "agent_id": DISPATCH,
            "title": format!("merge {t_after_2}"),
            "cost_units": 1,
        })),
    )
    .await;
    assert_eq!(s, 200, "{merge_after_2}");
    let merge_after_2_id = merge_after_2["id"].as_str().unwrap().to_owned();

    let res_after = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_after),
        )
        .unwrap();
    assert!(
        res_after.claimed.is_empty(),
        "stale after-merge Review candidate must be rejected when RunKind::Merge starts concurrently on any task in cand.tasks: {res_after:?}"
    );

    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{merge_after_2_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await
        .0,
        200
    );

    let prep_after_ok = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_review_req())
        })
        .unwrap();
    let res_after_ok = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_after_ok),
        )
        .unwrap();
    assert_eq!(res_after_ok.claimed.len(), 1, "{res_after_ok:?}");
    assert_eq!(res_after_ok.claimed[0].run.kind, RunKind::Review);
    assert!(
        res_after_ok.claimed[0]
            .run
            .title
            .as_deref()
            .is_some_and(|title| title.starts_with("after-merge ")),
        "expected after-merge LLM Review after concurrent Merge ends: {res_after_ok:?}"
    );
    assert_eq!(
        res_after_ok.claimed[0].tasks.len(),
        2,
        "expected both tasks in after-merge Review train: {res_after_ok:?}"
    );
}

#[tokio::test]
async fn revalidate_merge_rejects_stale_candidate_on_concurrent_void_ready_and_fallback() {
    use crate::ops::runs::{AFTER_MERGE_READY_NOTE_PREFIX, DET_AFTER_MERGE_FALLBACK_PREFIX};
    use board_proto::{DispatchClaimRequest, RunKind};

    let t = T::new();
    let tok = create_device(&t, "runner-merge-toctou").await;
    const DISPATCH: &str = "dispatch:runner-merge-toctou";

    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(DISPATCH),
            Some(json!({
                "id": DISPATCH,
                "device": "runner-merge-toctou",
                "runtime": "claude",
                "role": "coordinator",
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "mtoctou", &[REPO], 4).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/boards/mtoctou/coordinator",
            Some(DISPATCH),
            Some(json!({ "device": "runner-merge-toctou", "agent": DISPATCH })),
        )
        .await
        .0,
        200
    );

    let make_merge_req = || {
        crate::ops::dispatch::validate_claim(DispatchClaimRequest {
            device: "runner-merge-toctou".parse().unwrap(),
            free_units: 4,
            memory: None,
            runners: vec!["acp".to_owned(), "deterministic".to_owned()],
            capabilities: vec!["git:cloneable".to_owned(), "deploy:upgrade-conf".to_owned()],
            repos: vec![REPO.to_owned()],
            supported_kinds: vec![RunKind::Merge],
            quota_bucket: None,
            max_claims: Some(1),
        })
        .unwrap()
    };

    let db = t.state.db();

    let post_note = |task_id: String, agent: &'static str, kind: &'static str, text: String| {
        let t = &t;
        let tok = &tok;
        async move {
            let body = Some(json!({
                "agent": agent,
                "kind": kind,
                "text": text,
            }));
            if agent == DISPATCH {
                let (s, v) = send_as(
                    t,
                    tok,
                    "POST",
                    &format!("/v1/tasks/{task_id}/notes"),
                    Some(agent),
                    body,
                )
                .await;
                assert_eq!(s, 200, "{v}");
            } else {
                t.ok(
                    "POST",
                    &format!("/v1/tasks/{task_id}/notes"),
                    Some(agent),
                    body,
                )
                .await;
            }
        }
    };

    let close_task = |task_id: String| {
        let t = &t;
        async move {
            let (s, v) = t
                .done(
                    WORKER,
                    &task_id,
                    json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }]),
                )
                .await;
            assert_eq!(s.as_u16(), 200, "{v}");
        }
    };

    // 1. Fresh pre-merge Merge rejected when dispatcher voids standing review: pass concurrently.
    let t_pre_void = make_reviewed_task(
        &t,
        "mtoctou",
        "Fresh pre-merge void race",
        Some("review: pass. Clean.\npr: https://github.com/example/repo/pull/920"),
    )
    .await;
    let prep_pre_void = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_pre_void.has_candidate(RunKind::Merge, false, None, &t_pre_void));
    post_note(
        t_pre_void.clone(),
        DISPATCH,
        "decision",
        "review: void (re-review).".to_owned(),
    )
    .await;
    let res_pre_void = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_pre_void),
        )
        .unwrap();
    assert!(
        res_pre_void.claimed.is_empty(),
        "stale fresh pre-merge Merge must be rejected after concurrent review: void: {res_pre_void:?}"
    );
    close_task(t_pre_void).await;

    // 2. Fresh pre-merge Merge rejected when AFTER_MERGE_READY_NOTE lands concurrently
    //    (flipping the task from pre-merge into after-merge ready state).
    let t_pre_ready = make_reviewed_task(
        &t,
        "mtoctou",
        "Fresh pre-merge after-merge-ready race",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/921",
        ),
    )
    .await;
    let prep_pre_ready = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_pre_ready.has_candidate(RunKind::Merge, false, None, &t_pre_ready));
    post_note(
        t_pre_ready.clone(),
        DISPATCH,
        "note",
        format!(
            "{AFTER_MERGE_READY_NOTE_PREFIX} (pass #1):\npr: https://github.com/example/repo/pull/921\ncommit: 0123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes"
        ),
    )
    .await;
    let res_pre_ready = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_pre_ready),
        )
        .unwrap();
    assert!(
        res_pre_ready.claimed.is_empty(),
        "stale pre-merge Merge must be rejected once AFTER_MERGE_READY_NOTE lands concurrently: {res_pre_ready:?}"
    );

    // 3. Positive control: benign concurrent note on deterministic after-merge Merge still
    //    commits cleanly.
    let prep_det_benign = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_det_benign.has_candidate(RunKind::Merge, true, None, &t_pre_ready));
    post_note(
        t_pre_ready.clone(),
        WORKER,
        "note",
        "note: unrelated progress note".to_owned(),
    )
    .await;
    let res_det_benign = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_det_benign),
        )
        .unwrap();
    assert_eq!(
        res_det_benign.claimed.len(),
        1,
        "unrelated concurrent note must not reject valid deterministic after-merge Merge: {res_det_benign:?}"
    );
    assert!(
        res_det_benign.claimed[0]
            .run
            .title
            .as_deref()
            .is_some_and(|title| title.starts_with("after-merge-deploy ")),
        "{res_det_benign:?}"
    );
    // Park the deterministic after-merge Merge run in `waiting_external` to test resumed
    // waiting_external revalidation against a concurrent deterministic fallback note.
    let det_wait_run_id = res_det_benign.claimed[0].run.id.to_string();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{det_wait_run_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{det_wait_run_id}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "ci pending", "poll_count": 1 },
                "reason": "ci pending",
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(65));

    // 4. Resumed `waiting_external` deterministic after-merge Merge rejected on concurrent
    //    deterministic fallback finding note.
    let prep_det_wait_fallback = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_det_wait_fallback.has_candidate(
        RunKind::Merge,
        true,
        Some(&det_wait_run_id),
        &t_pre_ready,
    ));
    post_note(
        t_pre_ready.clone(),
        DISPATCH,
        "finding",
        format!(
            "{DET_AFTER_MERGE_FALLBACK_PREFIX} (ssh timeout). Falling back to LLM after-merge review judge."
        ),
    )
    .await;
    let res_det_wait_fallback = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_det_wait_fallback),
        )
        .unwrap();
    assert!(
        res_det_wait_fallback.claimed.is_empty(),
        "stale resumed waiting_external after-merge Merge must be rejected after concurrent fallback finding note: {res_det_wait_fallback:?}"
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{det_wait_run_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    close_task(t_pre_ready).await;

    // 5. Fresh deterministic after-merge Merge rejected on concurrent fallback finding note,
    //    and another fresh deterministic after-merge Merge rejected on concurrent review: void.
    let t_det_fresh_fb = make_reviewed_task(
        &t,
        "mtoctou",
        "Fresh det after-merge fallback race",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/922",
        ),
    )
    .await;
    post_note(
        t_det_fresh_fb.clone(),
        DISPATCH,
        "note",
        format!(
            "{AFTER_MERGE_READY_NOTE_PREFIX} (pass #1):\npr: https://github.com/example/repo/pull/922\ncommit: 1123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes"
        ),
    )
    .await;
    let prep_det_fresh_fb = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_det_fresh_fb.has_candidate(RunKind::Merge, true, None, &t_det_fresh_fb));
    post_note(
        t_det_fresh_fb.clone(),
        DISPATCH,
        "finding",
        format!(
            "{DET_AFTER_MERGE_FALLBACK_PREFIX} (deploy failed). Falling back to LLM after-merge review judge."
        ),
    )
    .await;
    let res_det_fresh_fb = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_det_fresh_fb),
        )
        .unwrap();
    assert!(
        res_det_fresh_fb.claimed.is_empty(),
        "stale fresh deterministic after-merge Merge must be rejected after concurrent fallback note: {res_det_fresh_fb:?}"
    );
    close_task(t_det_fresh_fb).await;

    let t_det_fresh_void = make_reviewed_task(
        &t,
        "mtoctou",
        "Fresh det after-merge void race",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/923",
        ),
    )
    .await;
    post_note(
        t_det_fresh_void.clone(),
        DISPATCH,
        "note",
        format!(
            "{AFTER_MERGE_READY_NOTE_PREFIX} (pass #1):\npr: https://github.com/example/repo/pull/923\ncommit: 2123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes"
        ),
    )
    .await;
    let prep_det_fresh_void = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_det_fresh_void.has_candidate(RunKind::Merge, true, None, &t_det_fresh_void));
    post_note(
        t_det_fresh_void.clone(),
        DISPATCH,
        "decision",
        "review: void (re-review).".to_owned(),
    )
    .await;
    let res_det_fresh_void = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_det_fresh_void),
        )
        .unwrap();
    assert!(
        res_det_fresh_void.claimed.is_empty(),
        "stale fresh deterministic after-merge Merge must be rejected after concurrent review: void: {res_det_fresh_void:?}"
    );
    close_task(t_det_fresh_void).await;

    // 6. Resumed `waiting_external` pre-merge Merge rejected on concurrent AFTER_MERGE_READY_NOTE,
    //    and resumed `waiting_external` deterministic after-merge Merge rejected on review: void.
    let t_wait_void = make_reviewed_task(
        &t,
        "mtoctou",
        "Waiting pre-merge void race",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/924",
        ),
    )
    .await;
    let prep_start = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    let started = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_start),
        )
        .unwrap();
    assert_eq!(started.claimed.len(), 1, "{started:?}");
    let wait_run_id = started.claimed[0].run.id.to_string();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{wait_run_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{wait_run_id}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "checks pending", "poll_count": 1 },
                "reason": "checks pending",
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(65));

    // Concurrent AFTER_MERGE_READY_NOTE rejects resumed waiting_external pre-merge Merge.
    let prep_wait_ready = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(
        prep_wait_ready.has_candidate(RunKind::Merge, false, Some(&wait_run_id), &t_wait_void,)
    );
    post_note(
        t_wait_void.clone(),
        DISPATCH,
        "note",
        format!(
            "{AFTER_MERGE_READY_NOTE_PREFIX} (pass #1):\npr: https://github.com/example/repo/pull/924\ncommit: 3123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes"
        ),
    )
    .await;
    let res_wait_ready = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_wait_ready),
        )
        .unwrap();
    assert!(
        res_wait_ready.claimed.is_empty(),
        "stale resumed waiting_external pre-merge Merge must be rejected after concurrent AFTER_MERGE_READY_NOTE: {res_wait_ready:?}"
    );

    // Concurrent review: void also rejects resumed waiting_external deterministic after-merge Merge
    // (re-prepared now that AFTER_MERGE_READY_NOTE exists while `wait_run_id` is still waiting_external).
    let prep_wait_void = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_wait_void.has_candidate(RunKind::Merge, true, Some(&wait_run_id), &t_wait_void,));
    post_note(
        t_wait_void.clone(),
        DISPATCH,
        "decision",
        "review: void (re-review).".to_owned(),
    )
    .await;
    let res_wait_void = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_wait_void),
        )
        .unwrap();
    assert!(
        res_wait_void.claimed.is_empty(),
        "stale resumed waiting_external after-merge Merge must be rejected after concurrent review: void: {res_wait_void:?}"
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{wait_run_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    close_task(t_wait_void).await;

    // 7. Resumed `waiting_external` pre-merge Merge: positive control on benign note, then
    //    rejected directly on concurrent review: void.
    let t_pre_wait_void = make_reviewed_task(
        &t,
        "mtoctou",
        "Waiting pre-merge direct void race",
        Some("review: pass. Clean.\npr: https://github.com/example/repo/pull/925"),
    )
    .await;
    let prep_start2 = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    let started2 = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_start2),
        )
        .unwrap();
    assert_eq!(started2.claimed.len(), 1, "{started2:?}");
    let wait_run_id2 = started2.claimed[0].run.id.to_string();
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{wait_run_id2}"),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{wait_run_id2}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "checks pending", "poll_count": 1 },
                "reason": "checks pending",
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(65));

    let prep_pre_wait_benign = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_pre_wait_benign.has_candidate(
        RunKind::Merge,
        false,
        Some(&wait_run_id2),
        &t_pre_wait_void,
    ));
    post_note(
        t_pre_wait_void.clone(),
        WORKER,
        "note",
        "note: benign concurrent note during waiting_external resume".to_owned(),
    )
    .await;
    let res_pre_wait_benign = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_pre_wait_benign),
        )
        .unwrap();
    assert_eq!(
        res_pre_wait_benign.claimed.len(),
        1,
        "unrelated concurrent note must not reject resumed waiting_external Merge: {res_pre_wait_benign:?}"
    );
    assert_eq!(
        res_pre_wait_benign.claimed[0].run.id.to_string(),
        wait_run_id2,
        "must resume the existing waiting_external merge run row"
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{wait_run_id2}"),
            None,
            Some(json!({ "state": "running", "agent_id": DISPATCH })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{wait_run_id2}"),
            None,
            Some(json!({
                "state": "waiting_external",
                "outcome": { "status": "deferred", "reason": "checks pending", "poll_count": 1 },
                "reason": "checks pending",
            })),
        )
        .await
        .0,
        200
    );
    t.advance(TimeDelta::seconds(65));

    let prep_pre_wait_void2 = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_pre_wait_void2.has_candidate(
        RunKind::Merge,
        false,
        Some(&wait_run_id2),
        &t_pre_wait_void,
    ));
    post_note(
        t_pre_wait_void.clone(),
        DISPATCH,
        "decision",
        "review: void (re-review).".to_owned(),
    )
    .await;
    let res_pre_wait_void = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_pre_wait_void2),
        )
        .unwrap();
    assert!(
        res_pre_wait_void.claimed.is_empty(),
        "stale resumed waiting_external pre-merge Merge must be rejected after concurrent review: void: {res_pre_wait_void:?}"
    );
    assert_eq!(
        send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{wait_run_id2}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );
    close_task(t_pre_wait_void).await;

    // 8. Fresh pre-merge Merge rejected when reviewer posts concurrent `review: fail`.
    let t_pre_fail = make_reviewed_task(
        &t,
        "mtoctou",
        "Fresh pre-merge review fail race",
        Some("review: pass. Clean.\npr: https://github.com/example/repo/pull/926"),
    )
    .await;
    let prep_pre_fail = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_merge_req())
        })
        .unwrap();
    assert!(prep_pre_fail.has_candidate(RunKind::Merge, false, None, &t_pre_fail));
    post_note(
        t_pre_fail.clone(),
        REVIEWER,
        "decision",
        "review: fail. Regression found.".to_owned(),
    )
    .await;
    let res_pre_fail = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_pre_fail),
        )
        .unwrap();
    assert!(
        res_pre_fail.claimed.is_empty(),
        "stale pre-merge Merge must be rejected after concurrent review: fail: {res_pre_fail:?}"
    );
}

#[tokio::test]
async fn revalidate_after_merge_review_rejects_stale_candidate_on_concurrent_events() {
    use crate::ops::runs::{AFTER_MERGE_READY_NOTE_PREFIX, DET_AFTER_MERGE_FALLBACK_PREFIX};
    use board_proto::{DispatchClaimRequest, RunKind};

    let t = T::new();
    let tok = create_device(&t, "runner-am-review").await;
    const DISPATCH: &str = "dispatch:runner-am-review";

    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/agents",
            Some(DISPATCH),
            Some(json!({
                "id": DISPATCH,
                "device": "runner-am-review",
                "runtime": "claude",
                "role": "coordinator",
            })),
        )
        .await
        .0,
        200
    );
    autopilot_board(&t, "amrev", &[REPO], 4).await;
    assert_eq!(
        send_as(
            &t,
            &tok,
            "POST",
            "/v1/boards/amrev/coordinator",
            Some(DISPATCH),
            Some(json!({ "device": "runner-am-review", "agent": DISPATCH })),
        )
        .await
        .0,
        200
    );

    let make_review_req = || {
        crate::ops::dispatch::validate_claim(DispatchClaimRequest {
            device: "runner-am-review".parse().unwrap(),
            free_units: 4,
            memory: None,
            runners: vec!["acp".to_owned(), "deterministic".to_owned()],
            capabilities: vec!["git:cloneable".to_owned(), "deploy:upgrade-conf".to_owned()],
            repos: vec![REPO.to_owned()],
            supported_kinds: vec![RunKind::Review],
            quota_bucket: None,
            max_claims: Some(1),
        })
        .unwrap()
    };

    let db = t.state.db();

    let post_note = |task_id: String, agent: &'static str, kind: &'static str, text: String| {
        let t = &t;
        let tok = &tok;
        async move {
            let body = Some(json!({
                "agent": agent,
                "kind": kind,
                "text": text,
            }));
            if agent == DISPATCH {
                let (s, v) = send_as(
                    t,
                    tok,
                    "POST",
                    &format!("/v1/tasks/{task_id}/notes"),
                    Some(agent),
                    body,
                )
                .await;
                assert_eq!(s, 200, "{v}");
            } else {
                t.ok(
                    "POST",
                    &format!("/v1/tasks/{task_id}/notes"),
                    Some(agent),
                    body,
                )
                .await;
            }
        }
    };

    let close_task = |task_id: String| {
        let t = &t;
        async move {
            let (s, v) = t
                .done(
                    WORKER,
                    &task_id,
                    json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }]),
                )
                .await;
            assert_eq!(s.as_u16(), 200, "{v}");
        }
    };

    // 1. After-merge Review rejected when dispatcher voids standing review: pass concurrently.
    let t_void = make_reviewed_task(
        &t,
        "amrev",
        "After-merge review void race",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: verify prod smoke test\npr: https://github.com/example/repo/pull/930",
        ),
    )
    .await;
    post_note(
        t_void.clone(),
        DISPATCH,
        "note",
        format!(
            "{AFTER_MERGE_READY_NOTE_PREFIX} (pass #1):\npr: https://github.com/example/repo/pull/930\ncommit: 4123456789abcdef0123456789abcdef01234567\nbase: main\nleft: verify prod smoke test"
        ),
    )
    .await;
    let prep_void = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_review_req())
        })
        .unwrap();
    assert!(prep_void.has_candidate(RunKind::Review, true, None, &t_void));
    post_note(
        t_void.clone(),
        DISPATCH,
        "decision",
        "review: void (re-review).".to_owned(),
    )
    .await;
    let res_void = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_void),
        )
        .unwrap();
    assert!(
        res_void.claimed.is_empty(),
        "stale after-merge Review must be rejected after concurrent review: void: {res_void:?}"
    );
    close_task(t_void).await;

    // 2. After-merge Review rejected when a newer review: pass supersedes the pass note
    //    without a subsequent AFTER_MERGE_READY_NOTE (invalidating after_merge_ready_at).
    let t_superseded = make_reviewed_task(
        &t,
        "amrev",
        "After-merge review superseded pass race",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: verify prod smoke test\npr: https://github.com/example/repo/pull/931",
        ),
    )
    .await;
    post_note(
        t_superseded.clone(),
        DISPATCH,
        "note",
        format!(
            "{AFTER_MERGE_READY_NOTE_PREFIX} (pass #1):\npr: https://github.com/example/repo/pull/931\ncommit: 5123456789abcdef0123456789abcdef01234567\nbase: main\nleft: verify prod smoke test"
        ),
    )
    .await;
    let prep_superseded = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_review_req())
        })
        .unwrap();
    assert!(prep_superseded.has_candidate(RunKind::Review, true, None, &t_superseded));
    post_note(
        t_superseded.clone(),
        REVIEWER,
        "decision",
        "review: pass. Re-reviewed.\ncheck: cargo test => 0\nafter merge: verify prod smoke test\npr: https://github.com/example/repo/pull/931".to_owned(),
    )
    .await;
    let res_superseded = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_superseded),
        )
        .unwrap();
    assert!(
        res_superseded.claimed.is_empty(),
        "stale after-merge Review must be rejected when a newer pass note invalidates after_merge_ready_at: {res_superseded:?}"
    );
    close_task(t_superseded).await;

    // 3. After-merge Review (fallback from deterministic deploy) rejected when a newer
    //    standard review: pass + AFTER_MERGE_READY_NOTE restores deterministic-deploy eligibility.
    let t_flip_det = make_reviewed_task(
        &t,
        "amrev",
        "After-merge review flips to det deploy",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/932",
        ),
    )
    .await;
    post_note(
        t_flip_det.clone(),
        DISPATCH,
        "note",
        format!(
            "{AFTER_MERGE_READY_NOTE_PREFIX} (pass #1):\npr: https://github.com/example/repo/pull/932\ncommit: 6123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes"
        ),
    )
    .await;
    post_note(
        t_flip_det.clone(),
        DISPATCH,
        "finding",
        format!(
            "{DET_AFTER_MERGE_FALLBACK_PREFIX} (transient ssh error). Falling back to LLM after-merge review judge."
        ),
    )
    .await;
    let prep_flip_det = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_review_req())
        })
        .unwrap();
    assert!(prep_flip_det.has_candidate(RunKind::Review, true, None, &t_flip_det));
    post_note(
        t_flip_det.clone(),
        REVIEWER,
        "decision",
        "review: pass. Re-verified.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/example/repo/pull/932".to_owned(),
    )
    .await;
    post_note(
        t_flip_det.clone(),
        DISPATCH,
        "note",
        format!(
            "{AFTER_MERGE_READY_NOTE_PREFIX} (pass #2):\npr: https://github.com/example/repo/pull/932\ncommit: 6123456789abcdef0123456789abcdef01234567\nbase: main\nleft: deploy/upgrade.sh --yes"
        ),
    )
    .await;
    let res_flip_det = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_flip_det),
        )
        .unwrap();
    assert!(
        res_flip_det.claimed.is_empty(),
        "stale LLM after-merge Review must be rejected when task becomes deterministic-deploy eligible concurrently: {res_flip_det:?}"
    );
    close_task(t_flip_det).await;

    // 4. Positive control: unrelated concurrent note on an after-merge Review task does not
    //    falsely reject a valid candidate.
    let t_ok = make_reviewed_task(
        &t,
        "amrev",
        "After-merge review benign concurrent note",
        Some(
            "review: pass. Clean.\ncheck: cargo test => 0\nafter merge: verify prod smoke test\npr: https://github.com/example/repo/pull/933",
        ),
    )
    .await;
    post_note(
        t_ok.clone(),
        DISPATCH,
        "note",
        format!(
            "{AFTER_MERGE_READY_NOTE_PREFIX} (pass #1):\npr: https://github.com/example/repo/pull/933\ncommit: 7123456789abcdef0123456789abcdef01234567\nbase: main\nleft: verify prod smoke test"
        ),
    )
    .await;
    let prep_ok = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_review_req())
        })
        .unwrap();
    assert!(prep_ok.has_candidate(RunKind::Review, true, None, &t_ok));
    post_note(
        t_ok.clone(),
        WORKER,
        "note",
        "note: unrelated worker note".to_owned(),
    )
    .await;
    let res_ok = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, DISPATCH, prep_ok),
        )
        .unwrap();
    assert_eq!(
        res_ok.claimed.len(),
        1,
        "unrelated concurrent note must not reject valid after-merge Review: {res_ok:?}"
    );
    assert_eq!(res_ok.claimed[0].run.kind, RunKind::Review);
    assert!(
        res_ok.claimed[0]
            .run
            .title
            .as_deref()
            .is_some_and(|title| title.starts_with("after-merge ")),
        "{res_ok:?}"
    );
}

#[tokio::test]
async fn multi_claim_excludes_goal_alongside_curate_housekeeping_and_command_on_same_board() {
    use board_proto::{DispatchClaimRequest, RunKind};

    let t = T::new();
    let tok = create_device(&t, "mac-multi-goal").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(ASKER, Some(REPO), None).await;
    let db = t.state.db();

    let arm_goal_board = |slug: &'static str, curate_every_secs: u64| {
        let t = &t;
        async move {
            autopilot_board(t, slug, &[REPO], 2).await;
            let (s, v) = t
                .as_user(
                    "PATCH",
                    &format!("/v1/boards/{slug}"),
                    Some(json!({
                        "goal": format!("Ship {slug} cleanly"),
                        "curate_every_secs": curate_every_secs
                    })),
                )
                .await;
            assert_eq!(s.as_u16(), 200, "{v}");
            let done_t = t.task(WORKER, slug, "Completed milestone").await;
            assert_eq!(t.claim(WORKER, &done_t).await.0, 200);
            assert_eq!(t.done(WORKER, &done_t, check(0)).await.0.as_u16(), 200);
        }
    };

    // 1. Curate + Goal on the same board (`b-curate`) alongside an idle Goal-only board
    //    (`b-goal-only`): both `Curate` and `Goal` are enumerated on `b-curate`, yet a single
    //    `max_claims = 4` call grants `Curate` on `b-curate` and `Goal` on `b-goal-only`,
    //    never `Goal` alongside `Curate` on `b-curate`.
    arm_goal_board("b-curate", 86_400).await;
    arm_goal_board("b-goal-only", 0).await;
    let _lazy_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "b-curate",
                "title": "Lazy proposal for curate",
                "body": "Proposal: low-priority cleanup deferred to curate",
                "priority": "p3"
            }),
        )
        .await;

    let prep_curate_goal = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(
                cx,
                crate::ops::dispatch::validate_claim(DispatchClaimRequest {
                    device: "mac-multi-goal".parse().unwrap(),
                    free_units: 8,
                    memory: None,
                    runners: vec!["acp".to_owned(), "deterministic".to_owned()],
                    capabilities: vec!["git:cloneable".to_owned()],
                    repos: vec![REPO.to_owned()],
                    supported_kinds: vec![RunKind::Curate, RunKind::Goal],
                    quota_bucket: None,
                    max_claims: Some(4),
                })
                .unwrap(),
            )
        })
        .unwrap();
    assert!(
        prep_curate_goal.has_board_candidate(RunKind::Curate, "b-curate")
            && prep_curate_goal.has_board_candidate(RunKind::Goal, "b-curate"),
        "expected both Curate and Goal to be enumerated on b-curate before commit_claim"
    );

    let (s, resp_curate) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-multi-goal",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["curate", "goal"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp_curate}");
    let claimed_curate: Vec<(&str, &str)> = resp_curate["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["board"].as_str().unwrap(),
                c["run"]["kind"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        claimed_curate,
        vec![("b-curate", "curate"), ("b-goal-only", "goal")],
        "single multi-claim call must not grant Goal alongside Curate on b-curate while still granting Goal on unrelated b-goal-only: {resp_curate}"
    );

    // 2. Housekeeping (`AnswerGoneAsker` on a blocked task) + Goal on the same board (`b-hk`):
    //    both `Housekeeping` and `Goal` are enumerated on `b-hk`, yet `max_claims = 4` grants
    //    only `Housekeeping` and never `Goal` alongside it.
    arm_goal_board("b-hk", 0).await;
    let blocked_t = t
        .task_with(
            WORKER,
            json!({
                "board": "b-hk",
                "title": "Blocked task waiting on answered ask",
                "auto": false
            }),
        )
        .await;
    assert_eq!(
        t.patch(
            WORKER,
            &blocked_t,
            json!({ "status": "blocked", "blocked_reason": "awaiting user choice" }),
        )
        .await
        .0,
        200
    );
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(ASKER),
            Some(json!({
                "agent": ASKER,
                "board": "b-hk",
                "task": blocked_t,
                "kind": "decision",
                "question": "Proceed with option A?",
                "options": ["Yes", "No"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "Yes" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.ok(
        "POST",
        &format!("/v1/agents/{ASKER}/state"),
        Some(ASKER),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;

    let prep_hk_goal = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(
                cx,
                crate::ops::dispatch::validate_claim(DispatchClaimRequest {
                    device: "mac-multi-goal".parse().unwrap(),
                    free_units: 8,
                    memory: None,
                    runners: vec!["acp".to_owned(), "deterministic".to_owned()],
                    capabilities: vec!["git:cloneable".to_owned()],
                    repos: vec![REPO.to_owned()],
                    supported_kinds: vec![RunKind::Housekeeping, RunKind::Goal],
                    quota_bucket: None,
                    max_claims: Some(4),
                })
                .unwrap(),
            )
        })
        .unwrap();
    assert!(
        prep_hk_goal.has_board_candidate(RunKind::Housekeeping, "b-hk")
            && prep_hk_goal.has_board_candidate(RunKind::Goal, "b-hk"),
        "expected both Housekeeping and Goal to be enumerated on b-hk before commit_claim"
    );

    let (s, resp_hk) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-multi-goal",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["housekeeping", "goal"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp_hk}");
    let claimed_hk: Vec<(&str, &str)> = resp_hk["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["board"].as_str().unwrap(),
                c["run"]["kind"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        claimed_hk,
        vec![("b-hk", "housekeeping")],
        "single multi-claim call must not grant Goal alongside Housekeeping on b-hk: {resp_hk}"
    );

    // 3. Queued `Command` + `Goal` on the same board (`b-cmd`):
    //    Verify both the live HTTP path (`max_claims = 4`) and a direct `commit_claim` call
    //    carrying both `Command` and `Goal` candidates for `b-cmd` grant strictly `Command`.
    arm_goal_board("b-cmd", 0).await;
    let prep_cmd_goal_only = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(
                cx,
                crate::ops::dispatch::validate_claim(DispatchClaimRequest {
                    device: "mac-multi-goal".parse().unwrap(),
                    free_units: 8,
                    memory: None,
                    runners: vec!["acp".to_owned(), "deterministic".to_owned()],
                    capabilities: vec!["git:cloneable".to_owned()],
                    repos: vec![REPO.to_owned()],
                    supported_kinds: vec![RunKind::Goal],
                    quota_bucket: None,
                    max_claims: Some(4),
                })
                .unwrap(),
            )
        })
        .unwrap();
    assert!(prep_cmd_goal_only.has_board_candidate(RunKind::Goal, "b-cmd"));

    let queued_cmd = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "b-cmd",
                "kind": "command",
                "device": "mac",
                "runner": "deterministic",
                "state": "queued",
                "title": "Run verification command",
                "cost_units": 1
            })),
        )
        .await;
    let queued_cmd_id = queued_cmd["id"].as_str().unwrap().to_owned();

    // First verify direct `commit_claim` with both `Command` and `Goal` candidates on `b-cmd`.
    let mut prep_cmd_and_goal = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(
                cx,
                crate::ops::dispatch::validate_claim(DispatchClaimRequest {
                    device: "mac-multi-goal".parse().unwrap(),
                    free_units: 8,
                    memory: None,
                    runners: vec!["acp".to_owned(), "deterministic".to_owned()],
                    capabilities: vec!["git:cloneable".to_owned()],
                    repos: vec![REPO.to_owned()],
                    supported_kinds: vec![RunKind::Command, RunKind::Goal],
                    quota_bucket: None,
                    max_claims: Some(4),
                })
                .unwrap(),
            )
        })
        .unwrap();
    prep_cmd_and_goal.merge_candidates_from(prep_cmd_goal_only);
    assert!(
        prep_cmd_and_goal.has_board_candidate(RunKind::Command, "b-cmd")
            && prep_cmd_and_goal.has_board_candidate(RunKind::Goal, "b-cmd")
    );
    let res_cmd = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| {
                crate::ops::dispatch::commit_claim(cx, "dispatch:mac-multi-goal", prep_cmd_and_goal)
            },
        )
        .unwrap();
    assert_eq!(res_cmd.claimed.len(), 1, "{res_cmd:?}");
    assert_eq!(res_cmd.claimed[0].run.kind, RunKind::Command);
    assert_eq!(res_cmd.claimed[0].run.id.as_str(), queued_cmd_id);

    // Also verify the live HTTP endpoint with a fresh queued `Command` on another goal-armed board.
    arm_goal_board("b-cmd-http", 0).await;
    let queued_http = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "b-cmd-http",
                "kind": "command",
                "device": "mac",
                "runner": "deterministic",
                "state": "queued",
                "title": "Run HTTP verification command",
                "cost_units": 1
            })),
        )
        .await;
    let queued_http_id = queued_http["id"].as_str().unwrap().to_owned();
    let (s, resp_cmd) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-multi-goal",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["command", "goal"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp_cmd}");
    let claimed_cmd = resp_cmd["claimed"].as_array().unwrap();
    assert_eq!(
        claimed_cmd.len(),
        1,
        "single multi-claim call must not grant Goal alongside Command on b-cmd-http: {resp_cmd}"
    );
    assert_eq!(claimed_cmd[0]["run"]["kind"], "command");
    assert_eq!(claimed_cmd[0]["run"]["id"], queued_http_id);
}

#[tokio::test]
async fn multi_claim_enforces_per_task_and_multi_task_exclusions_across_rounds() {
    use board_proto::{DispatchClaimRequest, RunKind};

    let t = T::new();
    let tok = create_device(&t, "mac-multi-excl").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    t.register(ASKER, Some(REPO), None).await;
    let db = t.state.db();

    let make_req = |kinds: Vec<RunKind>, max_claims: u32| {
        crate::ops::dispatch::validate_claim(DispatchClaimRequest {
            device: "mac-multi-excl".parse().unwrap(),
            free_units: 12,
            memory: None,
            runners: vec!["acp".to_owned(), "deterministic".to_owned()],
            capabilities: vec!["git:cloneable".to_owned()],
            repos: vec![REPO.to_owned()],
            supported_kinds: kinds,
            quota_bucket: None,
            max_claims: Some(max_claims),
        })
        .unwrap()
    };

    // 1. HTTP multi-claim: two answered asks on `t_hk1` + one answered ask on `t_hk2` + Goal
    //    trigger on the same board -> grants strictly ONE Housekeeping for `t_hk1` and ONE for
    //    `t_hk2`, never a second Housekeeping for `t_hk1` and never `Goal`.
    autopilot_board(&t, "b-excl", &[REPO], 2).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/b-excl",
            Some(json!({ "goal": "Keep board healthy", "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let done_t = t.task(WORKER, "b-excl", "Completed trigger").await;
    assert_eq!(t.claim(WORKER, &done_t).await.0, 200);
    assert_eq!(t.done(WORKER, &done_t, check(0)).await.0.as_u16(), 200);

    let t_hk1 = t
        .task_with(
            WORKER,
            json!({ "board": "b-excl", "title": "Blocked task 1", "auto": false }),
        )
        .await;
    let t_hk2 = t
        .task_with(
            WORKER,
            json!({ "board": "b-excl", "title": "Blocked task 2", "auto": false }),
        )
        .await;
    for tid in [&t_hk1, &t_hk2] {
        assert_eq!(
            t.patch(
                WORKER,
                tid,
                json!({ "status": "blocked", "blocked_reason": "waiting on ask" }),
            )
            .await
            .0,
            200
        );
    }
    for (tid, q) in [
        (&t_hk1, "First question on task 1"),
        (&t_hk1, "Second question on task 1"),
        (&t_hk2, "Only question on task 2"),
    ] {
        let ask_id = t
            .ok(
                "POST",
                "/v1/asks",
                Some(ASKER),
                Some(json!({
                    "agent": ASKER,
                    "board": "b-excl",
                    "task": tid,
                    "kind": "decision",
                    "question": q,
                    "options": ["A", "B"]
                })),
            )
            .await["id"]
            .as_i64()
            .unwrap();
        let (s, _) = t
            .as_user(
                "POST",
                &format!("/v1/asks/{ask_id}/answer"),
                Some(json!({ "answer": "A" })),
            )
            .await;
        assert_eq!(s.as_u16(), 200);
    }
    t.ok(
        "POST",
        &format!("/v1/agents/{ASKER}/state"),
        Some(ASKER),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;

    let (s, resp_hk) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-multi-excl",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["housekeeping", "goal"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp_hk}");
    let mut hk_tasks: Vec<&str> = resp_hk["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            assert_eq!(c["run"]["kind"], "housekeeping", "{resp_hk}");
            c["task_id"].as_str().unwrap()
        })
        .collect();
    hk_tasks.sort_unstable();
    let mut expected_hk = vec![t_hk1.as_str(), t_hk2.as_str()];
    expected_hk.sort_unstable();
    assert_eq!(
        hk_tasks, expected_hk,
        "must grant at most one Housekeeping per task and no Goal on b-excl: {resp_hk}"
    );

    // 2. Cross-kind per-task exclusion (`Merge` vs `Review` on the same task) inside one
    //    `commit_claim` burst: Round 0 grants `Merge`, updating `fresh.active_task_kinds` and
    //    `fresh.write_max_event_seq`; Round 1 must NOT grant `Review` on the same task.
    autopilot_board(&t, "b-rm", &[REPO], 2).await;
    let t_rm = make_reviewed_task(&t, "b-rm", "Cross-kind merge/review task", None).await;
    let prep_review = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Review], 2))
        })
        .unwrap();
    assert!(prep_review.has_candidate(RunKind::Review, false, None, &t_rm));

    let rev_run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "task_id": t_rm,
                "kind": "review",
                "device": "mac",
                "runner": "acp",
                "agent_id": REVIEWER,
                "state": "running"
            })),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_rm}/notes"),
        Some(REVIEWER),
        Some(json!({
            "agent": REVIEWER,
            "kind": "decision",
            "text": "review: pass. Ready to merge.\ncheck: cargo test => 0\npr: https://github.com/example/repo/pull/1"
        })),
    )
    .await;
    t.ok(
        "PATCH",
        &format!("/v1/runs/{}", rev_run["id"].as_str().unwrap()),
        Some(DISPATCH_MAC),
        Some(json!({ "state": "succeeded" })),
    )
    .await;

    let mut prep_merge_and_review = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(
                cx,
                make_req(vec![RunKind::Merge, RunKind::Review], 2),
            )
        })
        .unwrap();
    assert!(prep_merge_and_review.has_candidate(RunKind::Merge, false, None, &t_rm));
    prep_merge_and_review.merge_candidates_from(prep_review);
    let res_rm = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| {
                crate::ops::dispatch::commit_claim(
                    cx,
                    "dispatch:mac-multi-excl",
                    prep_merge_and_review,
                )
            },
        )
        .unwrap();
    assert_eq!(
        res_rm.claimed.len(),
        1,
        "must not grant Review alongside Merge for the same task in one multi-claim call: {res_rm:?}"
    );
    assert_eq!(res_rm.claimed[0].run.kind, RunKind::Merge);
    assert_eq!(
        res_rm.claimed[0].task_id.as_ref().map(|id| id.as_str()),
        Some(t_rm.as_str())
    );

    // 3. Multi-task `Verdict` overlap on a non-leading task (`fresh.active_verdict_tasks`):
    //    Batch 1 has `[p1, p2, p3]`; a second Verdict candidate with distinct key, cleared
    //    conflict keys, and lead task `p2` (`tasks = [p2, p3]`) must be rejected in Round 1.
    autopilot_board(&t, "b-verd", &[REPO], 2).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/b-verd",
            Some(json!({ "verdict_judges": true, "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let mut props = Vec::new();
    for i in 1..=3 {
        props.push(
            t.task_with(
                WORKER,
                json!({
                    "board": "b-verd",
                    "title": format!("Verdict proposal {i}"),
                    "body": format!("Proposal: overlap test {i}")
                }),
            )
            .await,
        );
    }
    let mut prep_verd = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Verdict], 2))
        })
        .unwrap();
    let mut prep_verd_overlap = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Verdict], 2))
        })
        .unwrap();
    prep_verd_overlap.rewrite_first_candidate_for_overlap_test(
        RunKind::Verdict,
        "verdict:b-verd:overlap",
        Some(&props[1]),
        &[&props[1], &props[2]],
        true,
    );
    prep_verd.merge_candidates_from(prep_verd_overlap);
    let res_verd = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:mac-multi-excl", prep_verd),
        )
        .unwrap();
    assert_eq!(
        res_verd.claimed.len(),
        1,
        "must not grant overlapping multi-task Verdict batch in Round 1: {res_verd:?}"
    );
    assert_eq!(res_verd.claimed[0].run.kind, RunKind::Verdict);

    // 4. Multi-task `Triage` overlap on a non-leading task (`fresh.active_triage_tasks`):
    //    Batch 1 has `[fb1, fb2, fb3]`; a second Triage candidate with distinct key, cleared
    //    conflict keys, and lead task `fb2` (`tasks = [fb2, fb3]`) must be rejected in Round 1.
    let mut fbs = Vec::new();
    for text in [
        "Slow command latency\ndetails alpha",
        "Broken cache invalidation\ndetails beta",
        "Stale lease expiration\ndetails gamma",
    ] {
        let fb = t
            .ok(
                "POST",
                "/v1/feedback",
                Some(WORKER),
                Some(json!({ "about": "board", "text": text })),
            )
            .await["task"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        fbs.push(fb);
    }
    assert_ne!(fbs[0], fbs[1]);
    assert_ne!(fbs[1], fbs[2]);
    assert_ne!(fbs[0], fbs[2]);
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let mut prep_tri = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Triage], 2))
        })
        .unwrap();
    let mut prep_tri_overlap = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Triage], 2))
        })
        .unwrap();
    prep_tri_overlap.rewrite_first_candidate_for_overlap_test(
        RunKind::Triage,
        "triage:overlap",
        Some(&fbs[1]),
        &[&fbs[1], &fbs[2]],
        true,
    );
    prep_tri.merge_candidates_from(prep_tri_overlap);
    let res_tri = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:mac-multi-excl", prep_tri),
        )
        .unwrap();
    assert_eq!(
        res_tri.claimed.len(),
        1,
        "must not grant overlapping multi-task Triage batch in Round 1: {res_tri:?}"
    );
    assert_eq!(res_tri.claimed[0].run.kind, RunKind::Triage);

    // 5. Same-board `Curate` exclusion (`fresh.active_curate_boards`): even with distinct key
    //    and cleared conflict keys, Round 1 must not grant a second Curate on the same board.
    autopilot_board(&t, "b-cur-dup", &[REPO], 2).await;
    let _p = t
        .task_with(
            WORKER,
            json!({
                "board": "b-cur-dup",
                "title": "Curate dup proposal",
                "body": "Proposal: triggers curate",
                "priority": "p3"
            }),
        )
        .await;
    let mut prep_cur = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Curate], 2))
        })
        .unwrap();
    let mut prep_cur_dup = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Curate], 2))
        })
        .unwrap();
    prep_cur_dup.rewrite_first_candidate_for_overlap_test(
        RunKind::Curate,
        "curate:b-cur-dup:dup",
        None,
        &[],
        true,
    );
    prep_cur.merge_candidates_from(prep_cur_dup);
    let res_cur = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:mac-multi-excl", prep_cur),
        )
        .unwrap();
    assert_eq!(
        res_cur.claimed.len(),
        1,
        "must not grant two Curate runs on the same board in one multi-claim call: {res_cur:?}"
    );
    assert_eq!(res_cur.claimed[0].run.kind, RunKind::Curate);
}

#[tokio::test]
async fn multi_claim_grants_disjoint_verdict_and_triage_batches_while_rejecting_overlaps() {
    use board_proto::{DispatchClaimRequest, RunKind};

    let t = T::new();
    let tok = create_device(&t, "mac-multi-disjoint").await;
    t.register(WORKER, Some(REPO), None).await;
    let db = t.state.db();

    let make_req = |kinds: Vec<RunKind>, max_claims: u32| {
        crate::ops::dispatch::validate_claim(DispatchClaimRequest {
            device: "mac-multi-disjoint".parse().unwrap(),
            free_units: 12,
            memory: None,
            runners: vec!["acp".to_owned(), "deterministic".to_owned()],
            capabilities: vec!["git:cloneable".to_owned()],
            repos: vec![REPO.to_owned()],
            supported_kinds: kinds,
            quota_bucket: None,
            max_claims: Some(max_claims),
        })
        .unwrap()
    };

    // 1. Two disjoint-parent Verdict groups on the same board claim together in a single
    //    live HTTP `max_claims >= 2` call (up to JUDGES_AT_ONCE = 2).
    autopilot_board(&t, "b-verd-disjoint", &[REPO], 2).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/b-verd-disjoint",
            Some(json!({ "verdict_judges": true, "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let parent_a = t
        .task_with(
            WORKER,
            json!({ "board": "b-verd-disjoint", "title": "Parent A", "auto": false }),
        )
        .await;
    let parent_b = t
        .task_with(
            WORKER,
            json!({ "board": "b-verd-disjoint", "title": "Parent B", "auto": false }),
        )
        .await;
    let pa1 = t
        .task_with(
            WORKER,
            json!({
                "board": "b-verd-disjoint",
                "parent": parent_a,
                "priority": "p1",
                "title": "Proposal A1",
                "body": "Proposal: disjoint group A item 1"
            }),
        )
        .await;
    let pa2 = t
        .task_with(
            WORKER,
            json!({
                "board": "b-verd-disjoint",
                "parent": parent_a,
                "priority": "p1",
                "title": "Proposal A2",
                "body": "Proposal: disjoint group A item 2"
            }),
        )
        .await;
    let pb1 = t
        .task_with(
            WORKER,
            json!({
                "board": "b-verd-disjoint",
                "parent": parent_b,
                "priority": "p1",
                "title": "Proposal B1",
                "body": "Proposal: disjoint group B item 1"
            }),
        )
        .await;
    let pb2 = t
        .task_with(
            WORKER,
            json!({
                "board": "b-verd-disjoint",
                "parent": parent_b,
                "priority": "p1",
                "title": "Proposal B2",
                "body": "Proposal: disjoint group B item 2"
            }),
        )
        .await;

    let (s, resp_verd) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-multi-disjoint",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["verdict"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp_verd}");
    let claimed_verd = resp_verd["claimed"].as_array().unwrap();
    assert_eq!(
        claimed_verd.len(),
        2,
        "two disjoint-parent Verdict groups on one board must claim together in one multi-claim call: {resp_verd}"
    );
    let mut verd_task_sets: Vec<Vec<String>> = claimed_verd
        .iter()
        .map(|c| {
            assert_eq!(c["run"]["kind"], "verdict");
            assert_eq!(c["board"], "b-verd-disjoint");
            let mut ids: Vec<String> = c["tasks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
            ids.sort();
            ids
        })
        .collect();
    verd_task_sets.sort();
    let mut expected_verd_sets = vec![
        {
            let mut v = vec![pa1.clone(), pa2.clone()];
            v.sort();
            v
        },
        {
            let mut v = vec![pb1.clone(), pb2.clone()];
            v.sort();
            v
        },
    ];
    expected_verd_sets.sort();
    assert_eq!(verd_task_sets, expected_verd_sets);

    // 2. Disjoint Verdict batches still claim together even when:
    //    (a) an unrelated event arrives between prepare_claim and commit_claim
    //        (commit_entry_event_seq > read_max_event_seq), AND
    //    (b) an overlapping candidate sits in the same PreparedClaim (rejected by
    //        fresh.active_verdict_tasks while the disjoint batch succeeds in Round 1).
    autopilot_board(&t, "b-verd-mix", &[REPO], 2).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/b-verd-mix",
            Some(json!({ "verdict_judges": true, "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let parent_c = t
        .task_with(
            WORKER,
            json!({ "board": "b-verd-mix", "title": "Parent C", "auto": false }),
        )
        .await;
    let parent_d = t
        .task_with(
            WORKER,
            json!({ "board": "b-verd-mix", "title": "Parent D", "auto": false }),
        )
        .await;
    let pc1 = t
        .task_with(
            WORKER,
            json!({
                "board": "b-verd-mix",
                "parent": parent_c,
                "priority": "p1",
                "title": "Proposal C1",
                "body": "Proposal: mix group C item 1"
            }),
        )
        .await;
    let pc2 = t
        .task_with(
            WORKER,
            json!({
                "board": "b-verd-mix",
                "parent": parent_c,
                "priority": "p1",
                "title": "Proposal C2",
                "body": "Proposal: mix group C item 2"
            }),
        )
        .await;
    let pd1 = t
        .task_with(
            WORKER,
            json!({
                "board": "b-verd-mix",
                "parent": parent_d,
                "priority": "p1",
                "title": "Proposal D1",
                "body": "Proposal: mix group D item 1"
            }),
        )
        .await;
    let mut prep_verd_mix = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Verdict], 3))
        })
        .unwrap();
    let mut prep_verd_dup = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Verdict], 3))
        })
        .unwrap();
    // Inject an overlapping Verdict batch sharing `pc2` with cleared conflict keys.
    prep_verd_dup.rewrite_first_candidate_for_overlap_test(
        RunKind::Verdict,
        "verdict:b-verd-mix:overlap",
        Some(&pc2),
        &[&pc2],
        true,
    );
    prep_verd_mix.merge_candidates_from(prep_verd_dup);
    // Emit an unrelated event on `b-verd-mix` between prepare and commit so
    // `commit_entry_event_seq != read_max_event_seq`.
    t.ok(
        "POST",
        &format!("/v1/tasks/{parent_c}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "note", "text": "unrelated board note" })),
    )
    .await;
    let res_verd_mix = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| {
                crate::ops::dispatch::commit_claim(cx, "dispatch:mac-multi-disjoint", prep_verd_mix)
            },
        )
        .unwrap();
    assert_eq!(
        res_verd_mix.claimed.len(),
        2,
        "must grant both disjoint Verdict batches while rejecting the overlapping one even after an unrelated event: {res_verd_mix:?}"
    );
    let mut mix_verd_sets: Vec<Vec<String>> = res_verd_mix
        .claimed
        .iter()
        .map(|c| {
            assert_eq!(c.run.kind, RunKind::Verdict);
            let mut ids: Vec<String> = c.tasks.iter().map(|id| id.as_str().to_owned()).collect();
            ids.sort();
            ids
        })
        .collect();
    mix_verd_sets.sort();
    let mut expected_mix_verd = vec![
        {
            let mut v = vec![pc1.clone(), pc2.clone()];
            v.sort();
            v
        },
        vec![pd1.clone()],
    ];
    expected_mix_verd.sort();
    assert_eq!(mix_verd_sets, expected_mix_verd);

    // 3. Two disjoint Triage runs on `board-feedback` claim together in a single live HTTP
    //    `max_claims >= 2` call (up to JUDGES_AT_ONCE = 2).
    let fb_exp_1 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Expedited triage issue 1\ndetails 1" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let fb_exp_2 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "t3", "text": "Expedited triage issue 2\ndetails 2" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    for fb_id in [&fb_exp_1, &fb_exp_2] {
        let ver = t.get_task(fb_id).await["version"].as_i64().unwrap();
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/tasks/{fb_id}"),
                Some(json!({ "version": ver, "expedited": true })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{v}");
    }

    let (s, resp_tri) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-multi-disjoint",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["triage"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp_tri}");
    let claimed_tri = resp_tri["claimed"].as_array().unwrap();
    assert_eq!(
        claimed_tri.len(),
        2,
        "two disjoint Triage runs on board-feedback must claim together in one multi-claim call: {resp_tri}"
    );
    let mut tri_tasks: Vec<String> = claimed_tri
        .iter()
        .map(|c| {
            assert_eq!(c["run"]["kind"], "triage");
            assert_eq!(c["board"], "board-feedback");
            let tasks = c["tasks"].as_array().unwrap();
            assert_eq!(tasks.len(), 1);
            tasks[0].as_str().unwrap().to_owned()
        })
        .collect();
    tri_tasks.sort();
    let mut expected_tri = vec![fb_exp_1.clone(), fb_exp_2.clone()];
    expected_tri.sort();
    assert_eq!(tri_tasks, expected_tri);

    // Cancel those two triage runs so board-feedback has room for two fresh disjoint Triage
    // runs in the next test.
    for c in claimed_tri {
        let run_id = c["run"]["id"].as_str().unwrap();
        assert_eq!(
            send_as(
                &t,
                &tok,
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                None,
                Some(json!({ "state": "cancelled" })),
            )
            .await
            .0,
            200
        );
    }

    // 4. Disjoint Triage runs still claim together after an unrelated event on `board-feedback`
    //    between prepare_claim and commit_claim, while an injected overlapping Triage candidate
    //    (with cleared conflict keys) is rejected via `fresh.active_triage_tasks`.
    let mut prep_tri_mix = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Triage], 3))
        })
        .unwrap();
    let mut prep_tri_dup = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Triage], 3))
        })
        .unwrap();
    prep_tri_dup.rewrite_first_candidate_for_overlap_test(
        RunKind::Triage,
        "triage:board-feedback:overlap",
        Some(&fb_exp_1),
        &[&fb_exp_1],
        true,
    );
    prep_tri_mix.merge_candidates_from(prep_tri_dup);
    t.ok(
        "POST",
        &format!("/v1/tasks/{fb_exp_1}/notes"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "kind": "note", "text": "unrelated feedback note" })),
    )
    .await;
    let res_tri_mix = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| {
                crate::ops::dispatch::commit_claim(cx, "dispatch:mac-multi-disjoint", prep_tri_mix)
            },
        )
        .unwrap();
    assert_eq!(
        res_tri_mix.claimed.len(),
        2,
        "must grant both disjoint Triage runs while rejecting the overlapping one even after an unrelated event: {res_tri_mix:?}"
    );
    let mut mix_tri_tasks: Vec<String> = res_tri_mix
        .claimed
        .iter()
        .map(|c| {
            assert_eq!(c.run.kind, RunKind::Triage);
            assert_eq!(c.tasks.len(), 1);
            c.tasks[0].as_str().to_owned()
        })
        .collect();
    mix_tri_tasks.sort();
    assert_eq!(mix_tri_tasks, expected_tri);

    // 5. Concurrent external `verdict` event in `(read_max_event_seq, commit_entry_event_seq]`
    //    still invalidates a stale prepared Verdict batch on the same board.
    autopilot_board(&t, "b-verd-ext", &[REPO], 2).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/b-verd-ext",
            Some(json!({ "verdict_judges": true, "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let pe1 = t
        .task_with(
            WORKER,
            json!({
                "board": "b-verd-ext",
                "priority": "p1",
                "title": "Proposal E1",
                "body": "Proposal: external concurrent verdict check"
            }),
        )
        .await;
    let prep_ext = db
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, make_req(vec![RunKind::Verdict], 2))
        })
        .unwrap();
    assert!(prep_ext.has_board_candidate(RunKind::Verdict, "b-verd-ext"));
    // Another caller emits a `run_created` event for `verdict` on `b-verd-ext` (even if it
    // already finished or is for another task) before `commit_claim` begins.
    let ext_run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "b-verd-ext",
                "kind": "verdict",
                "device": "mac",
                "runner": "acp",
                "state": "running"
            })),
        )
        .await;
    t.ok(
        "PATCH",
        &format!("/v1/runs/{}", ext_run["id"].as_str().unwrap()),
        Some(DISPATCH_MAC),
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    let res_ext = db
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:mac-multi-disjoint", prep_ext),
        )
        .unwrap();
    assert!(
        res_ext.claimed.is_empty(),
        "concurrent external verdict event before commit_claim entry must still invalidate stale prepared Verdict candidate for {pe1}: {res_ext:?}"
    );
}

#[tokio::test]
async fn housekeeping_answers_gone_review_judge_ask_on_blocked_task_and_skips_paused_auto_false() {
    let t = T::new();
    let tok = create_device(&t, "mac-hk").await;
    let (s, _) = send_as(
        &t,
        &tok,
        "PUT",
        "/v1/devices/mac-hk/heartbeat",
        None,
        Some(json!({ "runners": ["acp", "deterministic"], "repos": [REPO] })),
    )
    .await;
    assert_eq!(s, 200);

    let owner = "antigravity:worker-owner";
    let pre_reviewer = "antigravity:pre-reviewer";
    let am_judge = "antigravity:am-judge";
    let bystander = "antigravity:bystander";
    let paused_worker = "antigravity:paused-worker";
    for a in [owner, pre_reviewer, am_judge, bystander, paused_worker] {
        t.register_as(a, "antigravity", Some(REPO), None).await;
    }
    autopilot_board(&t, "dotfiles", &[REPO], 2).await;

    // 1. Task owned by ended worker, passed pre-merge with after-merge checks, merged,
    //    then blocked by an after-merge review judge via ask_user before that judge ended.
    let task_am = t
        .task(owner, "dotfiles", "Apply dotfiles on laptop-pro")
        .await;
    assert_eq!(t.claim(owner, &task_am).await.0, 200);
    assert_eq!(
        t.patch(owner, &task_am, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    let (s, pre_run) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "dotfiles",
            "task_id": task_am,
            "kind": "review",
            "origin": "managed",
            "device": "mac-hk",
            "runner": "acp",
            "agent_id": pre_reviewer,
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{pre_run}");
    t.ok(
        "POST",
        &format!("/v1/tasks/{task_am}/notes"),
        Some(pre_reviewer),
        Some(json!({
            "agent": pre_reviewer,
            "kind": "decision",
            "text": "review: pass. PR looks good.\npr: https://github.com/org/repo/pull/572\nafter merge: apply dotfiles on laptop-pro"
        })),
    )
    .await;
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{}", pre_run["id"].as_str().unwrap()),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(s, 200);

    // Dispatcher marks merged; after-merge judge runs, files an ask, sets blocked, and ends.
    let (s, reg_v) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/agents",
        Some("dispatch:mac-hk"),
        Some(json!({
            "id": "dispatch:mac-hk",
            "runtime": "antigravity",
            "device": "mac-hk",
            "role": "coordinator"
        })),
    )
    .await;
    assert_eq!(s, 200, "{reg_v}");
    let (s, note_v) = send_as(
        &t,
        &tok,
        "POST",
        &format!("/v1/tasks/{task_am}/notes"),
        Some("dispatch:mac-hk"),
        Some(json!({
            "agent": "dispatch:mac-hk",
            "kind": "note",
            "text": "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/org/repo/pull/572\ncommit: deadbeef\nbase: main\nleft: apply dotfiles on laptop-pro"
        })),
    )
    .await;
    assert_eq!(s, 200, "{note_v}");
    let (s, am_run) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "dotfiles",
            "task_id": task_am,
            "kind": "review",
            "origin": "managed",
            "device": "mac-hk",
            "runner": "acp",
            "agent_id": am_judge,
            "state": "running"
        })),
    )
    .await;
    assert_eq!(s, 200, "{am_run}");
    let ask_am = t
        .ok(
            "POST",
            "/v1/asks",
            Some(am_judge),
            Some(json!({
                "agent": am_judge,
                "board": "dotfiles",
                "task": task_am,
                "kind": "decision",
                "question": "Reason: only-me — laptop-pro is offline; bring it online?",
                "options": ["Bring laptop-pro online and apply", "Skip for now"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    assert_eq!(
        t.patch(
            am_judge,
            &task_am,
            json!({
                "status": "blocked",
                "blocked_reason": format!("waiting on ask #{ask_am}: laptop-pro offline")
            })
        )
        .await
        .0,
        200
    );
    let (s, _) = send_as(
        &t,
        &tok,
        "PATCH",
        &format!("/v1/runs/{}", am_run["id"].as_str().unwrap()),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(s, 200);
    // Worker owner is also ended (matching dotfiles-1172).
    t.ok(
        "POST",
        &format!("/v1/agents/{owner}/state"),
        Some(owner),
        Some(json!({ "state": "ended" })),
    )
    .await;
    // User answers ask_am.
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_am}/answer"),
            Some(json!({ "answer": "Bring laptop-pro online and apply" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // 2. A second task explicitly paused (`status = blocked`, `auto = false`) after its ask
    //    was answered must NOT schedule AnswerGoneAsker once its worker ends!
    let task_paused = t.task(paused_worker, "dotfiles", "Paused task").await;
    assert_eq!(t.claim(paused_worker, &task_paused).await.0, 200);
    let ask_paused = t
        .ok(
            "POST",
            "/v1/asks",
            Some(paused_worker),
            Some(json!({
                "agent": paused_worker,
                "board": "dotfiles",
                "task": task_paused,
                "kind": "decision",
                "question": "Continue or pause?",
                "options": ["Pause for later", "Continue"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    assert_eq!(
        t.patch(
            paused_worker,
            &task_paused,
            json!({
                "status": "blocked",
                "auto": false,
                "blocked_reason": "paused by user for later"
            })
        )
        .await
        .0,
        200
    );
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_paused}/answer"),
            Some(json!({ "answer": "Pause for later" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.ok(
        "POST",
        &format!("/v1/agents/{paused_worker}/state"),
        Some(paused_worker),
        Some(json!({ "state": "ended" })),
    )
    .await;

    // 3. A random non-reviewer bystander ask on another blocked task must NOT schedule
    //    AnswerGoneAsker.
    let task_other = t.task(owner, "dotfiles", "Blocked by owner").await;
    t.register_as(owner, "antigravity", Some(REPO), None).await;
    assert_eq!(t.claim(owner, &task_other).await.0, 200);
    assert_eq!(
        t.patch(
            owner,
            &task_other,
            json!({ "status": "blocked", "blocked_reason": "waiting on external thing" })
        )
        .await
        .0,
        200
    );
    let ask_bystander = t
        .ok(
            "POST",
            "/v1/asks",
            Some(bystander),
            Some(json!({
                "agent": bystander,
                "board": "dotfiles",
                "task": task_other,
                "kind": "decision",
                "question": "Unrelated question?",
                "options": ["Yes", "No"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_bystander}/answer"),
            Some(json!({ "answer": "Yes" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.ok(
        "POST",
        &format!("/v1/agents/{bystander}/state"),
        Some(bystander),
        Some(json!({ "state": "ended" })),
    )
    .await;

    // Claim housekeeping: ONLY `task_am` (answered ask from ended after-merge review judge)
    // is claimed; `task_paused` (`auto=false`) and `task_other` (non-reviewer bystander) are skipped!
    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-hk",
            "free_units": 8,
            "runners": ["deterministic"],
            "repos": [REPO],
            "supported_kinds": ["housekeeping"],
            "max_claims": 4
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    let claimed = resp["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "expected exactly one housekeeping claim (for after-merge judge ask): {resp}"
    );
    assert_eq!(claimed[0]["run"]["task_id"], task_am);
    assert_eq!(
        claimed[0]["housekeeping_action"]["action"],
        "answer_gone_asker"
    );
    assert_eq!(claimed[0]["housekeeping_action"]["ask_id"], ask_am);
    assert_eq!(claimed[0]["housekeeping_action"]["asker"], am_judge);
}

#[tokio::test]
async fn dispatch_claim_enforces_board_requires_alongside_task_requires() {
    let t = T::new();
    let linux_tok = create_device(&t, "worker-linux").await;
    let mac_tok = create_device(&t, "mac-air").await;
    let mac_xcode_tok = create_device(&t, "mac-pro").await;

    t.register(WORKER, Some(REPO), None).await;
    t.register(REVIEWER, Some(REPO), None).await;
    autopilot_board(&t, "orca-plugins", &[REPO], 4).await;
    t.ok(
        "PATCH",
        "/v1/boards/orca-plugins",
        None,
        Some(json!({ "requires": ["os:macos"] })),
    )
    .await;

    // Task 1 has no task-level requires (inherits board `os:macos`).
    let task_plain = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "board": "orca-plugins",
                "title": "Run orca CLI verify",
                "auto": true,
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Task 2 adds task-level `tool:xcode` on top of board `os:macos`.
    let task_xcode = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "board": "orca-plugins",
                "title": "Build macOS Swift helper",
                "auto": true,
                "requires": ["tool:xcode"],
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Task 3 is parked in `review` awaiting pre-merge review (no task-level requires).
    let task_review = make_reviewed_task(&t, "orca-plugins", "Review macOS plugin", None).await;

    // Task 4 has a passing pre-merge review and awaits deterministic `merge` (GitHub API only).
    let task_merge = make_reviewed_task(
        &t,
        "orca-plugins",
        "Merge reviewed plugin",
        Some("review: pass. All checks passed.\ncheck: bun run verify => 0\npr: https://github.com/example/repo/pull/401"),
    )
    .await;

    // Heartbeat Linux runner online so pathology and dispatch observe it.
    let (s, _) = send_as(
        &t,
        &linux_tok,
        "PUT",
        "/v1/devices/worker-linux/heartbeat",
        None,
        Some(json!({
            "capacity": { "max_runs": 4, "weight_units": 8 },
            "free_units": 8,
            "capabilities": ["os:linux", "arch:x86_64"],
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
        })),
    )
    .await;
    assert_eq!(s, 200);

    // 1. Linux runner MUST NOT claim worker or review runs from `orca-plugins`, and gets
    //    `requires` holds naming `os:macos`.
    let (s, linux_resp) = claim_as(
        &t,
        &linux_tok,
        json!({
            "device": "worker-linux",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:linux", "arch:x86_64"],
            "repos": [REPO],
            "supported_kinds": ["worker", "review"],
            "max_claims": 4,
        }),
    )
    .await;
    assert_eq!(s, 200, "{linux_resp}");
    assert!(
        linux_resp["claimed"].as_array().unwrap().is_empty(),
        "Linux runner must not claim os:macos board tasks: {linux_resp}"
    );
    let holds = linux_resp["holds_summary"].as_array().unwrap();
    assert!(
        holds.iter().any(|h| {
            h["reason"] == "requires"
                && h["count"].as_u64().unwrap_or(0) >= 3
                && h["detail"].as_str().unwrap_or("").contains("os:macos")
        }),
        "expected os:macos requires hold for workers + review on Linux: {holds:?}"
    );

    // 2. Deterministic pre-merge `merge` (GitHub API only) is NOT blocked by board `requires`.
    let (s, linux_merge) = claim_as(
        &t,
        &linux_tok,
        json!({
            "device": "worker-linux",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:linux", "arch:x86_64"],
            "repos": [REPO],
            "supported_kinds": ["merge"],
            "max_claims": 2,
        }),
    )
    .await;
    assert_eq!(s, 200, "{linux_merge}");
    assert_eq!(
        linux_merge["claimed"].as_array().unwrap().len(),
        1,
        "{linux_merge}"
    );
    assert_eq!(linux_merge["claimed"][0]["run"]["kind"], "merge");
    assert_eq!(linux_merge["claimed"][0]["run"]["task_id"], task_merge);

    // 3. Unschedulable pathology sweep recognizes board `requires` when only Linux is online.
    t.state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            crate::ops::pathology::sweep_pathologies,
        )
        .unwrap();
    t.advance(TimeDelta::minutes(61));
    let (s, _) = send_as(
        &t,
        &linux_tok,
        "PUT",
        "/v1/devices/worker-linux/heartbeat",
        None,
        Some(json!({
            "capacity": { "max_runs": 4, "weight_units": 8 },
            "free_units": 8,
            "capabilities": ["os:linux", "arch:x86_64"],
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
        })),
    )
    .await;
    assert_eq!(s, 200);
    let summary = t
        .state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            crate::ops::pathology::sweep_pathologies,
        )
        .unwrap();
    assert!(
        !summary.filed.is_empty(),
        "expected board-level os:macos tasks to trigger unschedulable when only Linux is online: {summary:?}"
    );
    let fb_tasks = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await;
    let unsched_body = fb_tasks
        .as_array()
        .unwrap()
        .iter()
        .find(|item| {
            item["title"]
                .as_str()
                .unwrap_or("")
                .contains(&format!("{task_plain} unschedulable"))
        })
        .expect("unschedulable feedback item for task_plain")["body"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        unsched_body.contains("Requires: os:macos"),
        "unschedulable body should report effective board requires: {unsched_body}"
    );

    // 4. macOS runner WITHOUT `tool:xcode` claims `task_plain` and `task_review`, while
    //    `task_xcode` is held for missing `tool:xcode`.
    let (s, mac_resp) = claim_as(
        &t,
        &mac_tok,
        json!({
            "device": "mac-air",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos", "arch:arm64"],
            "repos": [REPO],
            "supported_kinds": ["worker", "review"],
            "max_claims": 4,
        }),
    )
    .await;
    assert_eq!(s, 200, "{mac_resp}");
    let mac_claimed: Vec<&str> = mac_resp["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["run"]["task_id"].as_str())
        .collect();
    assert!(
        mac_claimed.contains(&task_plain.as_str()),
        "expected mac-air to claim {task_plain}: {mac_resp}"
    );
    assert!(
        mac_claimed.contains(&task_review.as_str()),
        "expected mac-air to claim review for {task_review}: {mac_resp}"
    );
    assert!(
        !mac_claimed.contains(&task_xcode.as_str()),
        "mac-air without tool:xcode must not claim {task_xcode}: {mac_resp}"
    );
    assert!(
        mac_resp["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| {
                h["reason"] == "requires"
                    && h["detail"].as_str().unwrap_or("").contains("tool:xcode")
            }),
        "expected tool:xcode hold on mac-air: {mac_resp}"
    );

    // 5. macOS runner WITH `tool:xcode` claims `task_xcode`.
    let (s, pro_resp) = claim_as(
        &t,
        &mac_xcode_tok,
        json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos", "arch:arm64", "tool:xcode"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2,
        }),
    )
    .await;
    assert_eq!(s, 200, "{pro_resp}");
    assert_eq!(
        pro_resp["claimed"].as_array().unwrap().len(),
        1,
        "{pro_resp}"
    );
    assert_eq!(pro_resp["claimed"][0]["run"]["task_id"], task_xcode);
}

#[tokio::test]
async fn multi_repo_board_dispatch_selects_target_repo_from_explicit_field_text_and_leases() {
    let t = T::new();
    const PRIMARY_REPO: &str = "github.com/acme/research-lab";
    const SECONDARY_REPO: &str = "github.com/acme/profiler";
    const PAPERS_REPO: &str = "github.com/acme/papers";

    let primary_tok = create_device(&t, "mac-primary").await;
    let secondary_tok = create_device(&t, "mac-secondary").await;
    t.register(WORKER, Some(PRIMARY_REPO), None).await;
    autopilot_board(&t, "multi", &[PRIMARY_REPO, SECONDARY_REPO, PAPERS_REPO], 4).await;

    for (dev, tok, repo) in [
        ("mac-primary", &primary_tok, PRIMARY_REPO),
        ("mac-secondary", &secondary_tok, SECONDARY_REPO),
    ] {
        assert_eq!(
            send_as(
                &t,
                tok,
                "PUT",
                &format!("/v1/devices/{dev}/heartbeat"),
                None,
                Some(json!({
                    "os": "macos",
                    "arch": "arm64",
                    "capacity": { "weight_units": 8, "mem_gib": 32, "cpu_cores": 8 },
                    "free_units": 8,
                    "capabilities": ["os:macos"],
                    "runners": ["acp", "deterministic"],
                    "repos": [repo],
                })),
            )
            .await
            .0,
            200
        );
    }

    // 1. Explicit `task.repo` targeting SECONDARY_REPO.
    let explicit_body = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "multi",
                "agent": WORKER,
                "title": "Fix zero-byte trace crash",
                "body": "Handles empty input gracefully.",
                "repo": SECONDARY_REPO,
                "auto": true,
            })),
        )
        .await;
    let t_explicit = explicit_body["id"].as_str().unwrap().to_owned();

    // 2. Unset `task.repo`, title prefix targets SECONDARY_REPO.
    let title_body = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "multi",
                "agent": WORKER,
                "title": "profiler: fix parser panic on empty log",
                "body": "Follow-up to multi-1.",
                "auto": true,
            })),
        )
        .await;
    let t_title = title_body["id"].as_str().unwrap().to_owned();

    // 3. Unset `task.repo`, body path targets SECONDARY_REPO.
    let body_path = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "multi",
                "agent": WORKER,
                "title": "Guard parser on empty file",
                "body": "Edit profiler/src/parser.rs to return an empty summary.",
                "auto": true,
            })),
        )
        .await;
    let t_body = body_path["id"].as_str().unwrap().to_owned();

    // 4. Unset `task.repo`, generic text, historical lease targets SECONDARY_REPO.
    let lease_task_body = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "multi",
                "agent": WORKER,
                "title": "Fix empty input panic",
                "body": "Add guard in src/lib.rs.",
                "auto": true,
            })),
        )
        .await;
    let t_lease = lease_task_body["id"].as_str().unwrap().to_owned();
    let lbody = t
        .ok(
            "POST",
            "/v1/leases",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "repo": SECONDARY_REPO,
                "task": t_lease,
                "globs": ["src/lib.rs"],
                "ttl_secs": 300,
            })),
        )
        .await;
    let lease_id = lbody["leases"][0]["id"].as_i64().unwrap();
    t.ok(
        "DELETE",
        &format!("/v1/leases/{lease_id}"),
        Some(WORKER),
        None,
    )
    .await;

    // 5. Primary-repo task whose body mentions ordinary English "papers" must NOT
    //    false-match PAPERS_REPO; it falls back to PRIMARY_REPO.
    let primary_task_body = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "multi",
                "agent": WORKER,
                "title": "Add PDF summary cache",
                "body": "When summarizing papers, cache extracted text in SQLite.",
                "auto": true,
            })),
        )
        .await;
    let t_primary = primary_task_body["id"].as_str().unwrap().to_owned();

    // `mac-primary` (only PRIMARY_REPO warm) must claim ONLY `t_primary`, and hold the four
    // SECONDARY_REPO tasks due to missing SECONDARY_REPO.
    let (s, p_resp) = claim_as(
        &t,
        &primary_tok,
        json!({
            "device": "mac-primary",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos"],
            "repos": [PRIMARY_REPO],
            "supported_kinds": ["worker"],
            "max_claims": 4,
        }),
    )
    .await;
    assert_eq!(s, 200, "{p_resp}");
    let p_claimed: Vec<&str> = p_resp["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["task_id"].as_str())
        .collect();
    assert_eq!(
        p_claimed,
        vec![t_primary.as_str()],
        "primary-only host must claim only the primary-repo task: {p_resp}"
    );
    assert!(
        p_resp["holds_summary"].as_array().unwrap().iter().any(|h| {
            h["reason"] == "repo" && h["detail"].as_str().unwrap_or("").contains(SECONDARY_REPO)
        }),
        "expected missing secondary repo hold on mac-primary: {p_resp}"
    );

    // Release `multi-5`'s leased run so all 4 board `parallel_tasks` slots are free for `mac-secondary`.
    let p_run_id = p_resp["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &primary_tok,
            "PATCH",
            &format!("/v1/runs/{p_run_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // `mac-secondary` (only SECONDARY_REPO warm) claims the secondary-repo tasks with
    // `repo:github.com/acme/profiler:write` conflict locks (not PRIMARY_REPO).
    let (s, s_resp) = claim_as(
        &t,
        &secondary_tok,
        json!({
            "device": "mac-secondary",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos"],
            "repos": [SECONDARY_REPO],
            "supported_kinds": ["worker"],
            "max_claims": 4,
        }),
    )
    .await;
    assert_eq!(s, 200, "{s_resp}");
    let s_claimed = s_resp["claimed"].as_array().unwrap();
    let s_ids: Vec<&str> = s_claimed
        .iter()
        .filter_map(|c| c["task_id"].as_str())
        .collect();
    assert!(
        s_ids.contains(&t_explicit.as_str())
            && s_ids.contains(&t_title.as_str())
            && s_ids.contains(&t_body.as_str())
            && s_ids.contains(&t_lease.as_str()),
        "secondary host should claim explicit, title-, body-, and lease-inferred tasks: {s_resp}"
    );
    for c in s_claimed {
        assert_eq!(
            c["repo"].as_str(),
            Some(SECONDARY_REPO),
            "claimed run must carry server-resolved target repo: {c}"
        );
        let keys: Vec<&str> = c["conflict_keys"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|k| k["key"].as_str())
            .collect();
        assert!(
            keys.contains(&format!("repo:{SECONDARY_REPO}:write").as_str()),
            "expected secondary repo write lock on {}: {keys:?}",
            c["task_id"]
        );
    }
}

#[tokio::test]
async fn multi_repo_dispatch_honors_leases_for_verdict_triage_command_and_uses_primary_for_goal() {
    let t = T::new();
    const PRIMARY_REPO: &str = "github.com/acme/research-lab";
    const SECONDARY_REPO: &str = "github.com/acme/profiler";

    let primary_tok = create_device(&t, "mac-primary").await;
    let secondary_tok = create_device(&t, "mac-secondary").await;
    t.register(WORKER, Some(PRIMARY_REPO), None).await;
    autopilot_board(&t, "multi", &[PRIMARY_REPO, SECONDARY_REPO], 4).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/multi",
            Some(json!({ "goal": "Ship multi-repo milestones", "verdict_judges": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    for (dev, tok, repo) in [
        ("mac-primary", &primary_tok, PRIMARY_REPO),
        ("mac-secondary", &secondary_tok, SECONDARY_REPO),
    ] {
        assert_eq!(
            send_as(
                &t,
                tok,
                "PUT",
                &format!("/v1/devices/{dev}/heartbeat"),
                None,
                Some(json!({
                    "os": "macos",
                    "arch": "arm64",
                    "capacity": { "weight_units": 8, "mem_gib": 32, "cpu_cores": 8 },
                    "free_units": 8,
                    "capabilities": ["os:macos"],
                    "runners": ["acp", "deterministic"],
                    "repos": [repo],
                })),
            )
            .await
            .0,
            200
        );
    }

    // 1. Verdict: proposal with generic text and a lease in SECONDARY_REPO must route to
    //    `mac-secondary` with `claimed[0].repo == SECONDARY_REPO`.
    let prop_body = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "multi",
                "agent": WORKER,
                "title": "Proposal: guard empty trace buffer",
                "body": "Avoid panic in src/lib.rs.",
                "auto": false,
                "priority": "p1",
                "proposal": true,
            })),
        )
        .await;
    let prop_id = prop_body["id"].as_str().unwrap().to_owned();
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "repo": SECONDARY_REPO,
            "task": prop_id,
            "globs": ["src/lib.rs"],
            "ttl_secs": 300,
        })),
    )
    .await;

    let (s, p_verdict) = claim_as(
        &t,
        &primary_tok,
        json!({
            "device": "mac-primary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [PRIMARY_REPO],
            "supported_kinds": ["verdict"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{p_verdict}");
    assert!(
        p_verdict["claimed"].as_array().unwrap().is_empty(),
        "primary-only host must not claim secondary-repo verdict: {p_verdict}"
    );
    let (s, s_verdict) = claim_as(
        &t,
        &secondary_tok,
        json!({
            "device": "mac-secondary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [SECONDARY_REPO],
            "supported_kinds": ["verdict"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{s_verdict}");
    assert_eq!(s_verdict["claimed"][0]["run"]["kind"], "verdict");
    assert_eq!(s_verdict["claimed"][0]["task_id"], prop_id);
    assert_eq!(s_verdict["claimed"][0]["repo"], SECONDARY_REPO);
    let verdict_run_id = s_verdict["claimed"][0]["run"]["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &secondary_tok,
            "PATCH",
            &format!("/v1/runs/{verdict_run_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // 2. Command: queued LLM command run linked to a task with a lease in SECONDARY_REPO must
    //    route to `mac-secondary` with `claimed[0].repo == SECONDARY_REPO`.
    let cmd_run = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "multi",
                "task_id": prop_id,
                "kind": "command",
                "device": "mac",
                "runner": "acp",
                "state": "queued",
                "title": "Verify secondary repo build",
                "cost_units": 1,
            })),
        )
        .await;
    let cmd_id = cmd_run["id"].as_str().unwrap().to_owned();
    let (s, p_cmd) = claim_as(
        &t,
        &primary_tok,
        json!({
            "device": "mac-primary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [PRIMARY_REPO],
            "supported_kinds": ["command"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{p_cmd}");
    assert!(
        p_cmd["claimed"].as_array().unwrap().is_empty(),
        "primary-only host must not claim secondary-repo command run: {p_cmd}"
    );
    let (s, s_cmd) = claim_as(
        &t,
        &secondary_tok,
        json!({
            "device": "mac-secondary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [SECONDARY_REPO],
            "supported_kinds": ["command"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{s_cmd}");
    assert_eq!(s_cmd["claimed"][0]["run"]["id"], cmd_id);
    assert_eq!(s_cmd["claimed"][0]["repo"], SECONDARY_REPO);
    assert_eq!(
        send_as(
            &t,
            &secondary_tok,
            "PATCH",
            &format!("/v1/runs/{cmd_id}"),
            None,
            Some(json!({ "state": "cancelled" })),
        )
        .await
        .0,
        200
    );

    // 3. Triage: feedback item on a multi-repo `board-feedback` board with a lease in
    //    SECONDARY_REPO must route to `mac-secondary` with `claimed[0].repo == SECONDARY_REPO`.
    let fb = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Slow check\ndetails in src/lib.rs" })),
        )
        .await;
    let fb_id = fb["task"]["id"].as_str().unwrap().to_owned();
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({
                "autopilot": true,
                "repos": [PRIMARY_REPO, SECONDARY_REPO],
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "repo": SECONDARY_REPO,
            "task": fb_id,
            "globs": ["src/lib.rs"],
            "ttl_secs": 300,
        })),
    )
    .await;
    t.advance(TimeDelta::seconds(91));
    let (s, p_triage) = claim_as(
        &t,
        &primary_tok,
        json!({
            "device": "mac-primary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [PRIMARY_REPO],
            "supported_kinds": ["triage"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{p_triage}");
    assert!(
        p_triage["claimed"].as_array().unwrap().is_empty(),
        "primary-only host must not claim secondary-repo triage: {p_triage}"
    );
    let (s, s_triage) = claim_as(
        &t,
        &secondary_tok,
        json!({
            "device": "mac-secondary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [SECONDARY_REPO],
            "supported_kinds": ["triage"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{s_triage}");
    assert_eq!(s_triage["claimed"][0]["run"]["kind"], "triage");
    assert_eq!(s_triage["claimed"][0]["task_id"], fb_id);
    assert_eq!(s_triage["claimed"][0]["repo"], SECONDARY_REPO);

    // 4. Goal: drop the proposal and finish a task targeting SECONDARY_REPO so `last_done_task`
    //    belongs to SECONDARY_REPO; `RunKind::Goal` must still resolve `PRIMARY_REPO`.
    let (s, _) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{prop_id}"),
            Some(json!({ "status": "dropped", "version": 1 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let done_secondary = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "multi",
                "agent": WORKER,
                "title": "Finish secondary milestone",
                "repo": SECONDARY_REPO,
                "auto": true,
            })),
        )
        .await;
    let done_id = done_secondary["id"].as_str().unwrap().to_owned();
    assert_eq!(t.claim(WORKER, &done_id).await.0, 200);
    assert_eq!(t.done(WORKER, &done_id, check(0)).await.0.as_u16(), 200);

    let (s, goal_resp) = claim_as(
        &t,
        &primary_tok,
        json!({
            "device": "mac-primary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [PRIMARY_REPO],
            "supported_kinds": ["goal"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{goal_resp}");
    assert_eq!(goal_resp["claimed"][0]["run"]["kind"], "goal");
    assert_eq!(goal_resp["claimed"][0]["task_id"], done_id);
    assert_eq!(goal_resp["claimed"][0]["repo"], PRIMARY_REPO);
}

#[tokio::test]
async fn multi_repo_verdict_batches_partition_by_effective_repo_and_scope_lock_keys() {
    let t = T::new();
    const PRIMARY_REPO: &str = "github.com/acme/research-lab";
    const SECONDARY_REPO: &str = "github.com/acme/profiler";

    let both_tok = create_device(&t, "mac-both").await;
    let primary_tok = create_device(&t, "mac-primary").await;
    let secondary_tok = create_device(&t, "mac-secondary").await;
    t.register(WORKER, Some(PRIMARY_REPO), None).await;

    autopilot_board(&t, "multi-verdict", &[PRIMARY_REPO, SECONDARY_REPO], 4).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/multi-verdict",
            Some(json!({ "verdict_judges": true, "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // 1. Root (`parent = None`) proposals targeting different repos on a multi-repo board must
    //    partition into separate Verdict batches with repo-scoped lock keys, even when the first
    //    proposal resolves to PRIMARY_REPO and another resolves to SECONDARY_REPO via lease.
    let p_prim_generic = t
        .task_with(
            WORKER,
            json!({
                "board": "multi-verdict",
                "priority": "p1",
                "auto": false,
                "proposal": true,
                "title": "Proposal: tighten root config parsing",
                "body": "Proposal: validate defaults in src/config.rs."
            }),
        )
        .await;
    let p_sec_explicit = t
        .task_with(
            WORKER,
            json!({
                "board": "multi-verdict",
                "priority": "p1",
                "auto": false,
                "proposal": true,
                "repo": SECONDARY_REPO,
                "title": "Proposal: fix profiler ring buffer wrap",
                "body": "Proposal: avoid off-by-one in src/ring.rs."
            }),
        )
        .await;
    let p_sec_lease = t
        .task_with(
            WORKER,
            json!({
                "board": "multi-verdict",
                "priority": "p1",
                "auto": false,
                "proposal": true,
                "title": "Proposal: guard empty sample slice",
                "body": "Proposal: check empty input in src/lib.rs."
            }),
        )
        .await;
    t.ok(
        "POST",
        "/v1/leases",
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "repo": SECONDARY_REPO,
            "task": p_sec_lease,
            "globs": ["src/lib.rs"],
            "ttl_secs": 300,
        })),
    )
    .await;
    let p_prim_explicit = t
        .task_with(
            WORKER,
            json!({
                "board": "multi-verdict",
                "priority": "p1",
                "auto": false,
                "proposal": true,
                "repo": PRIMARY_REPO,
                "title": "Proposal: log metric flush errors",
                "body": "Proposal: surface write failures in src/metrics.rs."
            }),
        )
        .await;

    let (s, resp) = claim_as(
        &t,
        &both_tok,
        json!({
            "device": "mac-both",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [PRIMARY_REPO, SECONDARY_REPO],
            "supported_kinds": ["verdict"],
            "max_claims": 4,
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    let claimed = resp["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        2,
        "multi-repo root proposals must emit two separate Verdict candidates (one per repo): {resp}"
    );

    let mut by_repo: std::collections::BTreeMap<String, (Vec<String>, Vec<String>, String)> =
        std::collections::BTreeMap::new();
    for item in claimed {
        assert_eq!(item["run"]["kind"], "verdict");
        let repo = item["repo"].as_str().unwrap().to_owned();
        let mut tasks: Vec<String> = item["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        tasks.sort();
        let lock_keys: Vec<String> = item["conflict_keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|k| k["key"].as_str().unwrap().to_owned())
            .collect();
        let run_id = item["run"]["id"].as_str().unwrap().to_owned();
        by_repo.insert(repo, (tasks, lock_keys, run_id));
    }

    let mut expected_primary = vec![p_prim_generic.clone(), p_prim_explicit.clone()];
    expected_primary.sort();
    let mut expected_secondary = vec![p_sec_explicit.clone(), p_sec_lease.clone()];
    expected_secondary.sort();

    let (prim_tasks, prim_locks, prim_run_id) = by_repo
        .get(PRIMARY_REPO)
        .expect("missing PRIMARY_REPO verdict batch");
    assert_eq!(prim_tasks, &expected_primary);
    assert_eq!(
        prim_locks,
        &vec![format!("verdict:multi-verdict:root:{PRIMARY_REPO}")]
    );

    let (sec_tasks, sec_locks, sec_run_id) = by_repo
        .get(SECONDARY_REPO)
        .expect("missing SECONDARY_REPO verdict batch");
    assert_eq!(sec_tasks, &expected_secondary);
    assert_eq!(
        sec_locks,
        &vec![format!("verdict:multi-verdict:root:{SECONDARY_REPO}")]
    );

    for run_id in [prim_run_id, sec_run_id] {
        assert_eq!(
            send_as(
                &t,
                &both_tok,
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                None,
                Some(json!({ "state": "cancelled" })),
            )
            .await
            .0,
            200
        );
    }
    for tid in [
        &p_prim_generic,
        &p_sec_explicit,
        &p_sec_lease,
        &p_prim_explicit,
    ] {
        let (s, _) = t
            .as_user(
                "PATCH",
                &format!("/v1/tasks/{tid}"),
                Some(json!({ "status": "dropped", "version": 1 })),
            )
            .await;
        assert_eq!(s.as_u16(), 200);
    }

    // 2. Proposals sharing the same explicit parent under different repos must route cleanly
    //    to single-repo devices without blocking each other via lock keys, while a sibling
    //    proposal targeting the same repo remains serialized on its repo-scoped lock key.
    let parent_id = t
        .task_with(
            WORKER,
            json!({
                "board": "multi-verdict",
                "title": "Parent epic",
                "auto": false,
            }),
        )
        .await;
    let c_prim = t
        .task_with(
            WORKER,
            json!({
                "board": "multi-verdict",
                "parent": parent_id,
                "priority": "p1",
                "auto": false,
                "proposal": true,
                "repo": PRIMARY_REPO,
                "title": "Proposal: primary child task",
                "body": "Proposal: update primary repo."
            }),
        )
        .await;
    let c_sec = t
        .task_with(
            WORKER,
            json!({
                "board": "multi-verdict",
                "parent": parent_id,
                "priority": "p1",
                "auto": false,
                "proposal": true,
                "repo": SECONDARY_REPO,
                "title": "Proposal: secondary child task",
                "body": "Proposal: update secondary repo."
            }),
        )
        .await;

    let (s, prim_claim) = claim_as(
        &t,
        &primary_tok,
        json!({
            "device": "mac-primary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [PRIMARY_REPO],
            "supported_kinds": ["verdict"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{prim_claim}");
    assert_eq!(prim_claim["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(prim_claim["claimed"][0]["repo"], PRIMARY_REPO);
    assert_eq!(prim_claim["claimed"][0]["tasks"], json!([c_prim]));
    assert_eq!(
        prim_claim["claimed"][0]["conflict_keys"][0]["key"],
        format!("verdict:multi-verdict:{parent_id}:{PRIMARY_REPO}")
    );

    // Add a second primary-repo proposal under the same parent while `c_prim`'s Verdict is active:
    // the repo-scoped lock key must keep it serialized, while `c_sec` in SECONDARY_REPO claims freely.
    let _c_prim_2 = t
        .task_with(
            WORKER,
            json!({
                "board": "multi-verdict",
                "parent": parent_id,
                "priority": "p1",
                "auto": false,
                "proposal": true,
                "repo": PRIMARY_REPO,
                "title": "Proposal: second primary child",
                "body": "Proposal: queued behind active primary verdict."
            }),
        )
        .await;
    let (s, prim_blocked) = claim_as(
        &t,
        &primary_tok,
        json!({
            "device": "mac-primary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [PRIMARY_REPO],
            "supported_kinds": ["verdict"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{prim_blocked}");
    assert!(
        prim_blocked["claimed"].as_array().unwrap().is_empty(),
        "active repo-scoped verdict lock must serialize sibling primary-repo proposals: {prim_blocked}"
    );

    let (s, sec_claim) = claim_as(
        &t,
        &secondary_tok,
        json!({
            "device": "mac-secondary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [SECONDARY_REPO],
            "supported_kinds": ["verdict"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{sec_claim}");
    assert_eq!(sec_claim["claimed"].as_array().unwrap().len(), 1);
    assert_eq!(sec_claim["claimed"][0]["repo"], SECONDARY_REPO);
    assert_eq!(sec_claim["claimed"][0]["tasks"], json!([c_sec]));
    assert_eq!(
        sec_claim["claimed"][0]["conflict_keys"][0]["key"],
        format!("verdict:multi-verdict:{parent_id}:{SECONDARY_REPO}")
    );

    // 3. Single-repo boards preserve the legacy `verdict:{board}:{parent}` lock key format.
    autopilot_board(&t, "single-verdict", &[PRIMARY_REPO], 4).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/single-verdict",
            Some(json!({ "verdict_judges": true, "curate_every_secs": 0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let single_prop = t
        .task_with(
            WORKER,
            json!({
                "board": "single-verdict",
                "priority": "p1",
                "auto": false,
                "proposal": true,
                "title": "Proposal: single-repo check",
                "body": "Proposal: keep single-repo lock key unchanged."
            }),
        )
        .await;
    let (s, single_claim) = claim_as(
        &t,
        &primary_tok,
        json!({
            "device": "mac-primary",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [PRIMARY_REPO],
            "supported_kinds": ["verdict"],
        }),
    )
    .await;
    assert_eq!(s, 200, "{single_claim}");
    assert_eq!(single_claim["claimed"][0]["tasks"], json!([single_prop]));
    assert_eq!(single_claim["claimed"][0]["repo"], PRIMARY_REPO);
    assert_eq!(
        single_claim["claimed"][0]["conflict_keys"][0]["key"],
        "verdict:single-verdict:root"
    );
}

#[tokio::test]
async fn release_away_owner_fast_releases_terminal_non_resumable_managed_workers_and_preserves_resumable_grace()
 {
    let t = T::new();
    let acp_tok = create_device(&t, "mac-acp").await;
    let oneshot_t3_tok = create_device(&t, "mac-t3-oneshot").await;
    let resumable_acp_tok = create_device(&t, "mac-acp-resumable").await;
    let t3_tok = create_device(&t, "mac-t3").await;
    let hk_tok = create_device(&t, "mac-hk").await;

    // Advertise runner capabilities on each device.
    for (tok, dev, runners, caps) in [
        (&acp_tok, "mac-acp", json!(["acp"]), json!(["runner:acp"])),
        (
            &oneshot_t3_tok,
            "mac-t3-oneshot",
            json!(["t3"]),
            json!(["runner:t3", "runner:t3:oneshot"]),
        ),
        (
            &resumable_acp_tok,
            "mac-acp-resumable",
            json!(["acp"]),
            json!(["runner:acp", "runner:acp:resumable"]),
        ),
        (&t3_tok, "mac-t3", json!(["t3"]), json!(["runner:t3"])),
    ] {
        let (s, body) = send_as(
            &t,
            tok,
            "PUT",
            &format!("/v1/devices/{dev}/heartbeat"),
            None,
            Some(json!({
                "role": "runner",
                "os": "macos",
                "arch": "aarch64",
                "capacity": { "weight_units": 8 },
                "free_units": 8,
                "runners": runners,
                "capabilities": caps,
                "repos": [REPO],
                "protocol_features": ["v1-json"]
            })),
        )
        .await;
        assert_eq!(s, 200, "{body}");
    }

    for slug in ["fast-hk-1", "fast-hk-2", "fast-hk-3", "fast-hk-4"] {
        autopilot_board(&t, slug, &[REPO], 4).await;
    }
    t.register(WORKER, Some(REPO), None).await;

    let claim_hk = || {
        json!({
            "device": "mac-hk",
            "free_units": 10,
            "max_claims": 10,
            "runners": ["deterministic"],
            "supported_kinds": ["housekeeping"]
        })
    };

    // Helper: create a doing task owned by `agent_id`, start a managed worker run on
    // `(device, runner)`, and transition it to `terminal_state` (or sweep-orphan if None).
    #[allow(clippy::too_many_arguments)]
    async fn setup_worker(
        t: &T,
        board: &str,
        tok: &str,
        device: &str,
        runner: &str,
        agent_id: &str,
        title: &str,
        terminal_state: Option<&str>,
    ) -> (String, String) {
        t.register(agent_id, Some(REPO), None).await;
        let task_id = t.task(WORKER, board, title).await;
        assert_eq!(t.claim(agent_id, &task_id).await.0, 200);
        let (s, run) = send_as(
            t,
            tok,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_id,
                "kind": "worker",
                "origin": "managed",
                "device": device,
                "runner": runner,
                "agent_id": agent_id,
                "state": "running",
                "lease_ttl_secs": 30
            })),
        )
        .await;
        assert_eq!(s, 200, "{run}");
        let run_id = run["id"].as_str().unwrap().to_owned();
        if let Some(state) = terminal_state {
            let (s, patched) = send_as(
                t,
                tok,
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                None,
                Some(json!({ "state": state, "reason": format!("test {state}") })),
            )
            .await;
            assert_eq!(s, 200, "{patched}");
        }
        (task_id, run_id)
    }

    // 1. Preempted, failed, started-cancelled, and succeeded-still-doing non-resumable ACP
    //    workers + oneshot t3 worker are ALL immediately claimable as ReleaseAwayOwner (0m wait).
    let (t_preempt, _) = setup_worker(
        &t,
        "fast-hk-1",
        &acp_tok,
        "mac-acp",
        "acp",
        "antigravity:run-preempted",
        "Preempted ACP worker",
        Some("preempted"),
    )
    .await;
    let (t_failed, _) = setup_worker(
        &t,
        "fast-hk-1",
        &acp_tok,
        "mac-acp",
        "acp",
        "antigravity:run-failed",
        "Failed ACP worker",
        Some("failed"),
    )
    .await;
    let (t_cancelled, _) = setup_worker(
        &t,
        "fast-hk-1",
        &acp_tok,
        "mac-acp",
        "acp",
        "antigravity:run-cancelled",
        "Cancelled ACP worker",
        Some("cancelled"),
    )
    .await;
    let (t_succeeded, _) = setup_worker(
        &t,
        "fast-hk-1",
        &acp_tok,
        "mac-acp",
        "acp",
        "antigravity:run-succeeded",
        "Succeeded still-doing ACP worker",
        Some("succeeded"),
    )
    .await;
    let (t_oneshot_t3, _) = setup_worker(
        &t,
        "fast-hk-2",
        &oneshot_t3_tok,
        "mac-t3-oneshot",
        "t3",
        "t3:run-oneshot",
        "Preempted oneshot t3 worker",
        Some("preempted"),
    )
    .await;

    // 2. Non-eligible owners that MUST keep existing 65m grace / protections:
    //    (a) Default resumable t3 worker after terminal run.
    let (t_resumable_t3, _) = setup_worker(
        &t,
        "fast-hk-2",
        &t3_tok,
        "mac-t3",
        "t3",
        "t3:run-resumable",
        "Resumable t3 worker",
        Some("preempted"),
    )
    .await;
    //    (b) ACP worker on device advertising `runner:acp:resumable`.
    let (t_resumable_acp, _) = setup_worker(
        &t,
        "fast-hk-2",
        &resumable_acp_tok,
        "mac-acp-resumable",
        "acp",
        "antigravity:run-resumable-acp",
        "Resumable ACP worker",
        Some("preempted"),
    )
    .await;
    //    (c) Interactive Orca owner (no managed run).
    let orca_owner = "orca:interactive-chat";
    t.register(orca_owner, Some(REPO), None).await;
    let t_interactive = t.task(WORKER, "fast-hk-2", "Interactive Orca task").await;
    assert_eq!(t.claim(orca_owner, &t_interactive).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/agents/{orca_owner}/state"),
        Some(orca_owner),
        Some(json!({ "state": "idle", "paused_until": null })),
    )
    .await;
    //    (d) Quota-paused non-resumable ACP worker (`paused_until > now`).
    let quota_owner = "antigravity:run-quota";
    let (t_quota, _) = setup_worker(
        &t,
        "fast-hk-3",
        &acp_tok,
        "mac-acp",
        "acp",
        quota_owner,
        "Quota-paused ACP worker",
        Some("preempted"),
    )
    .await;
    let resume_at = (t.state.now() + TimeDelta::hours(2)).to_rfc3339();
    t.ok(
        "POST",
        &format!("/v1/agents/{quota_owner}/state"),
        Some(quota_owner),
        Some(json!({ "state": "paused", "paused_until": resume_at })),
    )
    .await;
    //    (e) Preempted non-resumable ACP worker with an active delegated child.
    let delegating_owner = "antigravity:run-delegating";
    let (t_delegating, _) = setup_worker(
        &t,
        "fast-hk-3",
        &acp_tok,
        "mac-acp",
        "acp",
        delegating_owner,
        "Delegating ACP worker",
        Some("preempted"),
    )
    .await;
    t.ok(
        "POST",
        "/v1/agents",
        Some("antigravity:child-1"),
        Some(json!({
            "id": "antigravity:child-1",
            "runtime": "antigravity",
            "device": "mac",
            "role": "worker",
            "repo": REPO,
            "parent_agent": delegating_owner,
        })),
    )
    .await;
    //    (f) Preempted non-resumable ACP worker that has a newer active run.
    let active_retry_owner = "antigravity:run-active-retry";
    let (t_active_retry, _) = setup_worker(
        &t,
        "fast-hk-3",
        &acp_tok,
        "mac-acp",
        "acp",
        active_retry_owner,
        "ACP worker with live run",
        Some("preempted"),
    )
    .await;
    let (s, live_run) = send_as(
        &t,
        &acp_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": t_active_retry,
            "kind": "worker",
            "origin": "managed",
            "device": "mac-acp",
            "runner": "acp",
            "agent_id": active_retry_owner,
            "state": "running",
            "lease_ttl_secs": 300
        })),
    )
    .await;
    assert_eq!(s, 200, "{live_run}");

    // Claim housekeeping immediately (0m wait, no `idle_doing` notices), draining across
    // calls (`DISPATCH_MAX_CLAIMS_LIMIT` caps each call): ONLY the 5 eligible non-resumable
    // terminal tasks should be claimed.
    let mut claimed_tasks: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    loop {
        let (s, resp) = claim_as(&t, &hk_tok, claim_hk()).await;
        assert_eq!(s, 200, "{resp}");
        let batch = resp["claimed"].as_array().unwrap();
        if batch.is_empty() {
            break;
        }
        for c in batch {
            assert_eq!(c["run"]["kind"], "housekeeping");
            assert_eq!(c["housekeeping_action"]["action"], "release_away_owner");
            claimed_tasks.insert(
                c["housekeeping_action"]["task_id"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
    }
    let expected: std::collections::BTreeSet<String> =
        [t_preempt, t_failed, t_cancelled, t_succeeded, t_oneshot_t3]
            .into_iter()
            .collect();
    assert_eq!(
        claimed_tasks, expected,
        "expected only the 5 terminated non-resumable workers to fast-release; got {claimed_tasks:?}"
    );
    for protected in [
        &t_resumable_t3,
        &t_resumable_acp,
        &t_interactive,
        &t_quota,
        &t_delegating,
        &t_active_retry,
    ] {
        assert!(
            !claimed_tasks.contains(protected),
            "protected task {protected} must not fast-release"
        );
    }

    // 3. Orphaned non-resumable ACP run (lease expired -> `orphaned` while `agents.state` stays
    //    `running` for `end_unseen`) is ALSO immediately claimable, whereas an orphaned ACP agent
    //    that subsequently touches the board (`last_seen > ended_at`) is protected!
    let orphan_dead = "antigravity:run-orphan-dead";
    let (t_orphan_dead, _) = setup_worker(
        &t,
        "fast-hk-4",
        &acp_tok,
        "mac-acp",
        "acp",
        orphan_dead,
        "Orphaned dead ACP worker",
        None,
    )
    .await;
    let orphan_revived = "antigravity:run-orphan-revived";
    let (t_orphan_revived, _) = setup_worker(
        &t,
        "fast-hk-4",
        &acp_tok,
        "mac-acp",
        "acp",
        orphan_revived,
        "Orphaned revived ACP worker",
        None,
    )
    .await;
    t.advance(TimeDelta::seconds(31));
    assert!(t.sweep_runs() >= 2);
    // Orphaned agents remain `running` for `end_unseen`.
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM agents WHERE id = '{orphan_dead}' AND state = 'running'"
        )),
        1
    );
    // Revive `orphan_revived` by calling a board API after orphan `ended_at`.
    t.advance(TimeDelta::seconds(2));
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_orphan_revived}/notes"),
        Some(orphan_revived),
        Some(json!({
            "agent": orphan_revived,
            "kind": "note",
            "text": "still alive"
        })),
    )
    .await;

    let (s, resp2) = claim_as(&t, &hk_tok, claim_hk()).await;
    assert_eq!(s, 200, "{resp2}");
    let claimed2: Vec<String> = resp2["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            c["housekeeping_action"]["task_id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        claimed2,
        vec![t_orphan_dead],
        "orphaned dead ACP worker must fast-release while revived orphan stays protected: {resp2}"
    );

    // 4. Late `set_state(ended)` after run `ended_at` (which advances `last_seen > ended_at`)
    //    must NOT suppress fast-release, and a quota-paused non-resumable worker (`paused`
    //    whose `paused_until` later expires) must also fast-release once `now >= paused_until`.
    let late_end_owner = "antigravity:run-late-ended";
    let (t_late_end, _) = setup_worker(
        &t,
        "fast-hk-4",
        &acp_tok,
        "mac-acp",
        "acp",
        late_end_owner,
        "Late exit hook ended ACP worker",
        Some("preempted"),
    )
    .await;
    t.advance(TimeDelta::seconds(5));
    t.ok(
        "POST",
        &format!("/v1/agents/{late_end_owner}/state"),
        Some(late_end_owner),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;
    let (s, resp3) = claim_as(&t, &hk_tok, claim_hk()).await;
    assert_eq!(s, 200, "{resp3}");
    let claimed3: Vec<String> = resp3["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            c["housekeeping_action"]["task_id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        claimed3,
        vec![t_late_end],
        "late set_state(ended) advancing last_seen must not suppress fast-release: {resp3}"
    );

    // 5. Orphaned non-resumable ACP worker that filed an ask and had its task parked `blocked`
    //    (with `owner` cleared) must be picked up immediately by `AnswerGoneAsker` once the
    //    user answers the ask, without waiting `stale_secs` (30m) while `agents.state == 'running'`.
    let orphan_asker = "antigravity:run-orphan-asker";
    let (t_orphan_ask, _) = setup_worker(
        &t,
        "fast-hk-4",
        &acp_tok,
        "mac-acp",
        "acp",
        orphan_asker,
        "Orphaned ACP worker with ask",
        None,
    )
    .await;
    let ask_resp = t
        .ok(
            "POST",
            "/v1/asks",
            Some(orphan_asker),
            Some(json!({
                "agent": orphan_asker,
                "board": "fast-hk-4",
                "task": t_orphan_ask,
                "kind": "decision",
                "question": "Proceed with option A? Reason: design",
                "options": ["A", "B"]
            })),
        )
        .await;
    let orphan_ask_id = ask_resp["id"].as_i64().unwrap();
    t.advance(TimeDelta::seconds(31));
    assert!(t.sweep_runs() >= 1);
    // Simulate ReleaseAwayOwner releasing the away owner and parking `blocked` on the open ask.
    let (s, rel) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{t_orphan_ask}"),
            Some(json!({ "version": 2, "status": "open" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{rel}");
    let rel_ver = rel["version"].as_i64().unwrap();
    let (s, blk) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{t_orphan_ask}"),
            Some(json!({
                "version": rel_ver,
                "status": "blocked",
                "blocked_reason": format!("waiting on open ask #{orphan_ask_id}: owner {orphan_asker} away/ended")
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{blk}");
    // User answers the ask 1 minute later (well before stale_secs); `orphan_asker` is still
    // `running` with a recent `last_seen`, yet `AnswerGoneAsker` must claim it immediately!
    t.advance(TimeDelta::seconds(60));
    let (s, ans) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{orphan_ask_id}/answer"),
            Some(json!({ "answer": "A" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ans}");

    let (s, resp4) = claim_as(&t, &hk_tok, claim_hk()).await;
    assert_eq!(s, 200, "{resp4}");
    let answer_claims: Vec<String> = resp4["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["housekeeping_action"]["action"] == "answer_gone_asker")
        .map(|c| {
            c["housekeeping_action"]["task_id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        answer_claims,
        vec![t_orphan_ask],
        "answered ask from orphaned non-resumable ACP worker must trigger AnswerGoneAsker immediately: {resp4}"
    );
}

#[tokio::test]
async fn scheduler_and_pathology_match_bare_owner_repo_against_canonical_device_repo() {
    let t = T::new();
    const CANON_REPO: &str = "github.com/acme/docs-search";
    const BARE_REPO: &str = "acme/docs-search";

    let runner_tok = create_device(&t, "runner-1").await;
    t.register(WORKER, Some(CANON_REPO), None).await;
    autopilot_board(&t, "docs-search", &[CANON_REPO], 2).await;

    let hb_body = || {
        json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": 8, "mem_gib": 32, "cpu_cores": 8 },
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos"],
            "repos": [CANON_REPO],
        })
    };
    assert_eq!(
        send_as(
            &t,
            &runner_tok,
            "PUT",
            "/v1/devices/runner-1/heartbeat",
            None,
            Some(hb_body()),
        )
        .await
        .0,
        200
    );

    // 1. Pre-existing stored task with unnormalized bare `owner/repo` in SQLite.
    let legacy = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "docs-search",
                "agent": WORKER,
                "title": "Legacy stored bare owner/repo task",
                "auto": true,
            })),
        )
        .await;
    let legacy_id = legacy["id"].as_str().unwrap().to_owned();
    t.state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| {
                cx.db.execute(
                    "UPDATE tasks SET repo = ?1 WHERE id = ?2",
                    rusqlite::params![BARE_REPO, &legacy_id],
                )?;
                Ok(())
            },
        )
        .unwrap();

    // 2. Newly created task passing bare `owner/repo` via API stores canonical `github.com/...`.
    let created = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "docs-search",
                "agent": WORKER,
                "title": "API bare owner/repo task",
                "repo": BARE_REPO,
                "auto": true,
            })),
        )
        .await;
    let created_id = created["id"].as_str().unwrap().to_owned();
    assert_eq!(created["repo"], CANON_REPO);

    // 3. Pathology sweep must recognize `runner-1` as matching both tasks (0 unschedulable).
    let summary1 = t.sweep_pathologies();
    assert!(summary1.filed.is_empty(), "{summary1:?}");
    t.advance(TimeDelta::minutes(65));
    assert_eq!(
        send_as(
            &t,
            &runner_tok,
            "PUT",
            "/v1/devices/runner-1/heartbeat",
            None,
            Some(hb_body()),
        )
        .await
        .0,
        200
    );
    let summary2 = t.sweep_pathologies();
    assert!(summary2.filed.is_empty(), "{summary2:?}");

    // 4. Pull dispatch claims BOTH tasks on `runner-1` with canonical `repo`.
    let (s, resp) = claim_as(
        &t,
        &runner_tok,
        json!({
            "device": "runner-1",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["os:macos"],
            "repos": [CANON_REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2,
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    let claimed = resp["claimed"].as_array().unwrap();
    let mut claimed_pairs: Vec<(&str, &str)> = claimed
        .iter()
        .map(|c| {
            (
                c["run"]["task_id"].as_str().unwrap(),
                c["repo"].as_str().unwrap(),
            )
        })
        .collect();
    claimed_pairs.sort();
    let mut expected = vec![
        (legacy_id.as_str(), CANON_REPO),
        (created_id.as_str(), CANON_REPO),
    ];
    expected.sort();
    assert_eq!(claimed_pairs, expected, "{resp}");
}

#[tokio::test]
async fn conflict_yield_explicit_lease_release_preserves_prior_globs_for_next_peer() {
    let t = T::new();
    let tok = create_device(&t, "mac-conflict-yield-prior").await;
    t.register(WORKER, Some(REPO), None).await;
    t.register("t3:peer-a", Some(REPO), None).await;
    t.register("t3:peer-b", Some(REPO), None).await;
    autopilot_board(&t, "cyield", &[REPO], 4).await;

    // Task body names NO paths (mirroring fleet-hub-12), so prior leases are the only way
    // the scheduler learns it edits `src/main.blood` and `README.md`.
    let target = t
        .task_with(
            WORKER,
            json!({
                "board": "cyield",
                "title": "Add query interface",
                "body": "Expose read-only anomalies query",
                "priority": "p2"
            }),
        )
        .await;

    // Peer A holds `src/main.blood`.
    let peer_a = t.task("t3:peer-a", "cyield", "Peer A").await;
    assert_eq!(t.claim("t3:peer-a", &peer_a).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:peer-a"),
        Some(json!({
            "agent": "t3:peer-a",
            "task": peer_a,
            "repo": REPO,
            "globs": ["src/main.blood"]
        })),
    )
    .await;

    // Target's worker leases `src/main.blood` and `README.md`, hits a conflict with Peer A,
    // explicitly releases ALL of its leases, and yields back to `open`.
    assert_eq!(t.claim(WORKER, &target).await.0, 200);
    let leased = t
        .ok(
            "POST",
            "/v1/leases",
            Some(WORKER),
            Some(json!({
                "agent": WORKER,
                "task": target,
                "repo": REPO,
                "globs": ["src/main.blood", "README.md"]
            })),
        )
        .await;
    assert_eq!(leased["conflicts"].as_array().unwrap().len(), 1, "{leased}");
    for lease in leased["leases"].as_array().unwrap() {
        let lid = lease["id"].as_i64().unwrap();
        t.ok("DELETE", &format!("/v1/leases/{lid}"), Some(WORKER), None)
            .await;
    }
    assert_eq!(
        t.patch(WORKER, &target, json!({ "status": "open" }))
            .await
            .0,
        200
    );

    // Now Peer A finishes and releases its lease, while Peer B ALREADY holds `src/main.blood`.
    // `yield_suppression` by Peer A's lease ID has cleared, so `prior_globs_map` must still
    // hold `target` via `lease_overlap` against Peer B instead of spawning into a repeat conflict.
    let peer_b = t.task("t3:peer-b", "cyield", "Peer B").await;
    assert_eq!(t.claim("t3:peer-b", &peer_b).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:peer-b"),
        Some(json!({
            "agent": "t3:peer-b",
            "task": peer_b,
            "repo": REPO,
            "globs": ["src/main.blood"]
        })),
    )
    .await;
    assert_eq!(
        t.done(
            "t3:peer-a",
            &peer_a,
            json!([{ "kind": "check", "value": "ok", "exit_code": 0 }])
        )
        .await
        .0,
        200
    );

    let (s, r_held) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-conflict-yield-prior",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"]
        }),
    )
    .await;
    assert_eq!(s, 200, "{r_held}");
    assert!(
        r_held["claimed"].as_array().unwrap().is_empty(),
        "conflict-yielded prior globs must hold against next peer holding src/main.blood: {r_held}"
    );
    assert_eq!(r_held["holds_summary"][0]["reason"], "lease_overlap");

    // Once Peer B finishes too, `target` is claimed cleanly.
    assert_eq!(
        t.done(
            "t3:peer-b",
            &peer_b,
            json!([{ "kind": "check", "value": "ok", "exit_code": 0 }])
        )
        .await
        .0,
        200
    );
    let (s2, r_ok) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-conflict-yield-prior",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"]
        }),
    )
    .await;
    assert_eq!(s2, 200, "{r_ok}");
    assert_eq!(r_ok["claimed"].as_array().unwrap().len(), 1, "{r_ok}");
    assert_eq!(r_ok["claimed"][0]["task_id"], target);
}

#[tokio::test]
async fn non_rust_extensions_and_root_files_gate_lease_overlap() {
    let t = T::new();
    let tok = create_device(&t, "mac-blood-root").await;
    t.register("t3:peer-blood", Some(REPO), None).await;
    autopilot_board(&t, "bloodb", &[REPO], 4).await;

    let peer = t.task("t3:peer-blood", "bloodb", "Active Blood task").await;
    assert_eq!(t.claim("t3:peer-blood", &peer).await.0, 200);
    t.ok(
        "POST",
        "/v1/leases",
        Some("t3:peer-blood"),
        Some(json!({
            "agent": "t3:peer-blood",
            "task": peer,
            "repo": REPO,
            "globs": ["src/main.blood", "README.md"]
        })),
    )
    .await;

    let blood_task = t
        .task_with(
            "t3:peer-blood",
            json!({
                "board": "bloodb",
                "title": "Add collector to src/main.blood",
                "body": "Wire new subcommand in src/main.blood",
                "priority": "p2"
            }),
        )
        .await;
    let readme_task = t
        .task_with(
            "t3:peer-blood",
            json!({
                "board": "bloodb",
                "title": "Document collector in README.md",
                "body": "Update README.md with usage examples",
                "priority": "p2"
            }),
        )
        .await;

    let (s, resp) = claim_as(
        &t,
        &tok,
        json!({
            "device": "mac-blood-root",
            "free_units": 8,
            "runners": ["acp"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    assert!(
        resp["claimed"].as_array().unwrap().is_empty(),
        "both .blood and root README.md tasks must be held by active lease_overlap: {resp}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(DISTINCT task_id) FROM scheduler_holds \
             WHERE reason = 'lease_overlap' AND task_id IN ('{blood_task}', '{readme_task}')"
        )),
        2
    );
}

#[tokio::test]
async fn tiered_spillover_cross_tier_idle_yield_zero_wait_saturation_and_20s_grace() {
    let t = T::new();
    let air_tok = create_device(&t, "laptop-air").await;
    let mbp_tok = create_device(&t, "laptop-mbp").await;
    let pro_tok = create_device(&t, "laptop-pro").await;
    let repo_b = "github.com/example/fleet-spill-b";
    let all_repos = [REPO, repo_b];
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "fleet", &[REPO], 4).await;
    autopilot_board(&t, "fleet-b", &[repo_b], 4).await;

    for (dev, pref) in [("laptop-air", 20), ("laptop-mbp", 20), ("laptop-pro", 5)] {
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/admin/devices/{dev}"),
                Some(json!({ "preference": pref })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{v}");
    }

    let hb = |units: u32, free: u32| {
        json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": units, "mem_gib": 16, "cpu_cores": 8 },
            "free_units": free,
            "capabilities": [],
            "runners": ["acp", "deterministic"],
            "repos": all_repos,
            "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1", "sse-v1"]
        })
    };
    let t_ref = &t;
    let send_hb = |tok: &str, name: &str, units: u32, free: u32| {
        let tok = tok.to_owned();
        let name = name.to_owned();
        let body = hb(units, free);
        async move {
            assert_eq!(
                send_as(
                    t_ref,
                    &tok,
                    "PUT",
                    &format!("/v1/devices/{name}/heartbeat"),
                    None,
                    Some(body),
                )
                .await
                .0,
                200
            );
        }
    };
    send_hb(&air_tok, "laptop-air", 4, 4).await;
    send_hb(&mbp_tok, "laptop-mbp", 4, 4).await;
    send_hb(&pro_tok, "laptop-pro", 12, 12).await;

    let t1 = t.task(WORKER, "fleet", "Primary task 1").await;
    let t2 = t.task(WORKER, "fleet", "Primary task 2").await;
    let t3 = t.task(WORKER, "fleet", "Primary task 3").await;
    let t4 = t.task(WORKER, "fleet", "Primary task 4").await;
    let t5 = t.task(WORKER, "fleet-b", "Spillover task 5").await;

    // 1. Cross-tier IDLE yield: laptop-pro (pref=5, 0u active, 12/12u free) MUST yield
    //    even while completely idle because primary tier peers (pref=20) report headroom.
    let (s, c_pro_yield) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 12, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{c_pro_yield}");
    assert!(
        c_pro_yield["claimed"].as_array().unwrap().is_empty(),
        "idle lower-tier Pro must yield to online higher-tier primary peers: {c_pro_yield}"
    );
    let ty_hold = c_pro_yield["holds_summary"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["reason"] == "tier_yield")
        .unwrap_or_else(|| panic!("expected tier_yield hold summary: {c_pro_yield}"));
    let ty_detail = ty_hold["detail"].as_str().unwrap();
    assert!(
        ty_detail.contains("tier(home=false, pref=5)")
            && ty_detail.contains("tier(home=false, pref=20)")
            && ty_detail.contains("12/12u free")
            && ty_detail.contains("0u active")
            && ty_detail.contains("4/4u free")
            && ty_detail.contains("grace 20s"),
        "tier_yield Trail Rule detail must include tiers, effective_free, active/cap, and grace: {ty_detail}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{t1}' AND reason = 'tier_yield'"
        )),
        1,
        "top candidate t1 must record its tier_yield hold"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{t2}' AND reason = 'tier_yield'"
        )),
        0,
        "shadowed t2 on the same board must not accumulate premature tier_yield holds"
    );
    // Verify `GET /v1/scheduler/holds?reason=tier_yield` accepts and returns the new reason.
    let holds_resp = t
        .ok("GET", "/v1/scheduler/holds?reason=tier_yield", None, None)
        .await;
    assert!(
        holds_resp["total"].as_u64().unwrap_or(0) >= 1,
        "{holds_resp}"
    );
    assert!(
        holds_resp["holds"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "tier_yield" && h["task_id"] == t1),
        "{holds_resp}"
    );

    // 2. Same-tier LeastAllocated spreading + higher-tier non-yield:
    //    - Air claims t1 (drops to 2/4 = 50%).
    //    - Busy Air yields to idle same-tier laptop-mbp (4/4 = 100%) with `load_spread`.
    //    - laptop-mbp claims t2 (drops to 2/4 = 50%).
    //    - Now BOTH Air (2/4 = 50%) and laptop-mbp (2/4 = 50%) are busier than idle Pro (12/12 = 100%),
    //      yet Air NEVER yields to lower-tier Pro and claims t3 (drops to 0/4 = 0%)!
    //    - laptop-mbp claims t4 (drops to 0/4 = 0%) — NEVER yields to lower-tier Pro!
    let (s, ca1) = claim_as(
        &t,
        &air_tok,
        default_claim_body("laptop-air", 4, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{ca1}");
    assert_eq!(ca1["claimed"].as_array().unwrap().len(), 1);

    let (s, ca_spread) = claim_as(
        &t,
        &air_tok,
        default_claim_body("laptop-air", 2, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{ca_spread}");
    assert!(
        ca_spread["claimed"].as_array().unwrap().is_empty(),
        "busy Air must yield to idle same-tier laptop-mbp: {ca_spread}"
    );
    assert!(
        ca_spread["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "load_spread"),
        "same-tier spread must emit load_spread (not tier_yield): {ca_spread}"
    );

    let (s, cm1) = claim_as(
        &t,
        &mbp_tok,
        default_claim_body("laptop-mbp", 4, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{cm1}");
    assert_eq!(cm1["claimed"].as_array().unwrap().len(), 1);

    let (s, ca2) = claim_as(
        &t,
        &air_tok,
        default_claim_body("laptop-air", 2, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{ca2}");
    assert_eq!(
        ca2["claimed"].as_array().unwrap().len(),
        1,
        "higher-tier Air (50%) must never yield to idle lower-tier Pro (100%): {ca2}"
    );

    let (s, cm2) = claim_as(
        &t,
        &mbp_tok,
        default_claim_body("laptop-mbp", 2, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{cm2}");
    assert_eq!(
        cm2["claimed"].as_array().unwrap().len(),
        1,
        "higher-tier laptop-mbp (50%) must never yield to idle lower-tier Pro (100%): {cm2}"
    );

    // 3. Zero-wait saturation spillover: BOTH Air (0/4u) and laptop-mbp (0/4u) are now saturated
    //    (effective_free = 0 < cost_units = 2). Pro immediately claims the 5th task at t + 0s!
    let (s, c_spill) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 12, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{c_spill}");
    assert_eq!(
        c_spill["claimed"].as_array().unwrap().len(),
        1,
        "Pro must spill over immediately (0s) once all higher-tier peers lack capacity: {c_spill}"
    );
    let mut claimed_ids: Vec<String> = [&ca1, &cm1, &ca2, &cm2, &c_spill]
        .iter()
        .map(|r| r["claimed"][0]["task_id"].as_str().unwrap().to_owned())
        .collect();
    claimed_ids.sort();
    let mut expected_ids = vec![t1, t2, t3, t4, t5];
    expected_ids.sort();
    assert_eq!(claimed_ids, expected_ids);

    // 4. 20s anti-stranding grace expiry: complete Air's runs and tasks so Air advertises
    //    headroom (4/4u) while never claiming a newly queued task t6. Pro yields at t=0s and
    //    t=15s (deduped), then rescues at t=21s (>= 20s grace)!
    for resp in [&ca1, &ca2] {
        let rid = resp["claimed"][0]["run"]["id"].as_str().unwrap();
        let tid = resp["claimed"][0]["task_id"].as_str().unwrap();
        for st in ["running", "succeeded"] {
            assert_eq!(
                send_as(
                    &t,
                    &air_tok,
                    "PATCH",
                    &format!("/v1/runs/{rid}"),
                    None,
                    Some(json!({ "state": st })),
                )
                .await
                .0,
                200
            );
        }
        assert_eq!(t.claim(WORKER, tid).await.0, 200);
        assert_eq!(t.done(WORKER, tid, check(0)).await.0.as_u16(), 200);
    }
    send_hb(&air_tok, "laptop-air", 4, 4).await;
    send_hb(&pro_tok, "laptop-pro", 12, 10).await;

    let t6 = t.task(WORKER, "fleet", "Anti-stranding grace task 6").await;
    let (s, cg0) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 10, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{cg0}");
    assert!(cg0["claimed"].as_array().unwrap().is_empty(), "{cg0}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{t6}' AND reason = 'tier_yield'"
        )),
        1
    );

    // At +15s (< 20s grace), still yields and deduplicates the Trail Rule hold row.
    t.advance(TimeDelta::seconds(15));
    let (s, cg15) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 10, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{cg15}");
    assert!(
        cg15["claimed"].as_array().unwrap().is_empty(),
        "must still hold before 20s grace expires: {cg15}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{t6}' AND reason = 'tier_yield'"
        )),
        1,
        "tier_yield holds must deduplicate within the 20s grace window"
    );

    // At +21s (>= 20s grace), Pro rescues t6 even while Air is still online with 4/4u free.
    t.advance(TimeDelta::seconds(6));
    let (s, cg21) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 10, &all_repos),
    )
    .await;
    assert_eq!(s, 200, "{cg21}");
    assert_eq!(
        cg21["claimed"][0]["task_id"], t6,
        "Pro must claim once 20s anti-stranding grace elapses: {cg21}"
    );
}

#[tokio::test]
async fn tiered_spillover_preserves_heavy_home_devices_affinity_warm_repo_and_spawn_backoff() {
    let t = T::new();
    let air_tok = create_device(&t, "laptop-air").await;
    let pro_tok = create_device(&t, "laptop-pro").await;
    let repo_only_pro = "github.com/example/pro-local-only";
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "shared", &[REPO], 4).await;
    autopilot_board(&t, "pro-home", &[REPO], 4).await;
    autopilot_board(&t, "pro-warm", &[repo_only_pro], 4).await;

    // Pin `pro-home` board to `laptop-pro`.
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/boards/pro-home",
            Some(json!({ "home_devices": ["laptop-pro"] })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    // Air: pref=20 with `weight=heavy:PreferNoSchedule`. Pro: pref=5 untainted.
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/admin/devices/laptop-air",
            Some(json!({
                "preference": 20,
                "taints": [{ "key": "weight", "value": "heavy", "effect": "prefer_no_schedule" }]
            })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/admin/devices/laptop-pro",
            Some(json!({ "preference": 5 })),
        )
        .await
        .0
        .as_u16(),
        200
    );

    let t_ref = &t;
    let send_hb = |tok: &str, name: &str, units: u32, free: u32, caps: &[&str], repos: &[&str]| {
        let tok = tok.to_owned();
        let name = name.to_owned();
        let body = json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": units, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": free,
            "capabilities": caps,
            "runners": ["acp", "deterministic"],
            "repos": repos,
            "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1", "git-clone-on-demand-v1"]
        });
        async move {
            assert_eq!(
                send_as(
                    t_ref,
                    &tok,
                    "PUT",
                    &format!("/v1/devices/{name}/heartbeat"),
                    None,
                    Some(body),
                )
                .await
                .0,
                200
            );
        }
    };
    send_hb(&air_tok, "laptop-air", 14, 14, &["git:cloneable"], &[REPO]).await;
    send_hb(
        &pro_tok,
        "laptop-pro",
        12,
        12,
        &["git:cloneable"],
        &[REPO, repo_only_pro],
    )
    .await;

    let complete_run_and_task = |tok: &str, run_id: &str, task_id: &str| {
        let tok = tok.to_owned();
        let run_id = run_id.to_owned();
        let task_id = task_id.to_owned();
        async move {
            for st in ["running", "succeeded"] {
                assert_eq!(
                    send_as(
                        t_ref,
                        &tok,
                        "PATCH",
                        &format!("/v1/runs/{run_id}"),
                        None,
                        Some(json!({ "state": st })),
                    )
                    .await
                    .0,
                    200
                );
            }
            assert_eq!(t_ref.claim(WORKER, &task_id).await.0, 200);
            assert_eq!(t_ref.done(WORKER, &task_id, check(0)).await.0.as_u16(), 200);
        }
    };

    // 1. `weight=heavy` task: idle Air yields to untainted Pro (`tier_yield`), and Pro claims
    //    directly without yielding to higher-pref Air.
    let heavy_id = t
        .task_with(
            WORKER,
            json!({ "board": "shared", "title": "Heavy Rust build", "weight": "heavy" }),
        )
        .await;
    let (s, c_air_heavy) =
        claim_as(&t, &air_tok, default_claim_body("laptop-air", 14, &[REPO])).await;
    assert_eq!(s, 200, "{c_air_heavy}");
    assert!(
        c_air_heavy["claimed"].as_array().unwrap().is_empty()
            && c_air_heavy["holds_summary"]
                .as_array()
                .unwrap()
                .iter()
                .any(|h| h["reason"] == "tier_yield"),
        "soft-tainted Air must yield weight=heavy to untainted Pro: {c_air_heavy}"
    );
    let (s, c_pro_heavy) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 12, &[REPO, repo_only_pro]),
    )
    .await;
    assert_eq!(s, 200, "{c_pro_heavy}");
    assert_eq!(c_pro_heavy["claimed"][0]["task_id"], heavy_id);
    complete_run_and_task(
        &pro_tok,
        c_pro_heavy["claimed"][0]["run"]["id"].as_str().unwrap(),
        &heavy_id,
    )
    .await;
    send_hb(
        &pro_tok,
        "laptop-pro",
        12,
        12,
        &["git:cloneable"],
        &[REPO, repo_only_pro],
    )
    .await;

    // 2. Pro-pinned `home_devices`: idle Air yields to Pro (`tier_yield`), and Pro claims directly.
    let home_id = t.task(WORKER, "pro-home", "Pro-pinned board task").await;
    let (s, c_air_home) =
        claim_as(&t, &air_tok, default_claim_body("laptop-air", 14, &[REPO])).await;
    assert_eq!(s, 200, "{c_air_home}");
    assert!(
        c_air_home["claimed"].as_array().unwrap().is_empty()
            && c_air_home["holds_summary"]
                .as_array()
                .unwrap()
                .iter()
                .any(|h| h["reason"] == "tier_yield"),
        "Air must yield pro-home task to home_device Pro: {c_air_home}"
    );
    let (s, c_pro_home) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 12, &[REPO, repo_only_pro]),
    )
    .await;
    assert_eq!(s, 200, "{c_pro_home}");
    assert_eq!(c_pro_home["claimed"][0]["task_id"], home_id);
    complete_run_and_task(
        &pro_tok,
        c_pro_home["claimed"][0]["run"]["id"].as_str().unwrap(),
        &home_id,
    )
    .await;
    send_hb(
        &pro_tok,
        "laptop-pro",
        12,
        12,
        &["git:cloneable"],
        &[REPO, repo_only_pro],
    )
    .await;

    // 3. Explicit `affinity.prefer_device = "laptop-pro"`: Air yields to Pro, Pro claims directly.
    let aff_id = t
        .task_with(
            WORKER,
            json!({
                "board": "shared",
                "title": "Affinity pinned to Pro",
                "affinity": { "prefer_device": "laptop-pro" }
            }),
        )
        .await;
    let (s, c_air_aff) =
        claim_as(&t, &air_tok, default_claim_body("laptop-air", 14, &[REPO])).await;
    assert_eq!(s, 200, "{c_air_aff}");
    assert!(
        c_air_aff["claimed"].as_array().unwrap().is_empty()
            && c_air_aff["holds_summary"]
                .as_array()
                .unwrap()
                .iter()
                .any(|h| h["reason"] == "tier_yield"),
        "Air must yield prefer_device=laptop-pro task to Pro: {c_air_aff}"
    );
    let (s, c_pro_aff) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 12, &[REPO, repo_only_pro]),
    )
    .await;
    assert_eq!(s, 200, "{c_pro_aff}");
    assert_eq!(c_pro_aff["claimed"][0]["task_id"], aff_id);
    complete_run_and_task(
        &pro_tok,
        c_pro_aff["claimed"][0]["run"]["id"].as_str().unwrap(),
        &aff_id,
    )
    .await;
    send_hb(
        &pro_tok,
        "laptop-pro",
        12,
        12,
        &["git:cloneable"],
        &[REPO, repo_only_pro],
    )
    .await;

    // 4. Warm-repo preservation: Pro has `repo_only_pro` warm while Air only has `git:cloneable`
    //    (cold), so Pro claims directly without yielding to Air.
    let warm_id = t.task(WORKER, "pro-warm", "Warm repo on Pro").await;
    let (s, c_pro_warm) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 12, &[REPO, repo_only_pro]),
    )
    .await;
    assert_eq!(s, 200, "{c_pro_warm}");
    assert_eq!(
        c_pro_warm["claimed"][0]["task_id"], warm_id,
        "Pro with warm repo must not yield to higher-pref peer lacking warm repo: {c_pro_warm}"
    );
    complete_run_and_task(
        &pro_tok,
        c_pro_warm["claimed"][0]["run"]["id"].as_str().unwrap(),
        &warm_id,
    )
    .await;
    send_hb(
        &pro_tok,
        "laptop-pro",
        12,
        12,
        &["git:cloneable"],
        &[REPO, repo_only_pro],
    )
    .await;

    // 5. Higher-tier peer in `spawn_backoff`: Pro claims immediately (0s spillover) instead of
    //    yielding to backed-off Air.
    let bo_id = t.task(WORKER, "shared", "Backed off on Air").await;
    let (s, fail_run) = send_as(
        &t,
        &air_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": bo_id,
            "board": "shared",
            "kind": "worker",
            "device": "laptop-air",
            "runner": "acp",
            "state": "leased"
        })),
    )
    .await;
    assert_eq!(s, 200, "{fail_run}");
    let fr_id = fail_run["id"].as_str().unwrap();
    assert_eq!(
        send_as(
            &t,
            &air_tok,
            "PATCH",
            &format!("/v1/runs/{fr_id}"),
            None,
            Some(json!({ "state": "failed" })),
        )
        .await
        .0,
        200
    );
    let (s, c_pro_bo) = claim_as(
        &t,
        &pro_tok,
        default_claim_body("laptop-pro", 12, &[REPO, repo_only_pro]),
    )
    .await;
    assert_eq!(s, 200, "{c_pro_bo}");
    assert_eq!(
        c_pro_bo["claimed"][0]["task_id"], bo_id,
        "Pro must spill over immediately when higher-tier Air is in spawn_backoff: {c_pro_bo}"
    );
}

#[tokio::test]
async fn memory_pressure_causes_immediate_spillover_and_logs_metrics_in_trail_records() {
    let t = T::new();
    let air_tok = create_device(&t, "laptop-air").await;
    let pro_tok = create_device(&t, "laptop-pro").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "mem-spill", &[REPO], 4).await;

    // Higher-tier Air (pref=20) -> lower-tier Pro (pref=5).
    for (dev, pref) in [("laptop-air", 20), ("laptop-pro", 5)] {
        assert_eq!(
            t.as_user(
                "PATCH",
                &format!("/v1/admin/devices/{dev}"),
                Some(json!({ "preference": pref })),
            )
            .await
            .0
            .as_u16(),
            200
        );
    }

    let send_hb = |tok: &str, name: &str, units: u32, free: u32, mem: serde_json::Value| {
        let tok = tok.to_owned();
        let name = name.to_owned();
        let t_ref = &t;
        async move {
            let (s, resp) = send_as(
                t_ref,
                &tok,
                "PUT",
                &format!("/v1/devices/{name}/heartbeat"),
                None,
                Some(json!({
                    "os": "macos",
                    "arch": "arm64",
                    "capacity": { "weight_units": units, "mem_gib": 16, "cpu_cores": 8 },
                    "free_units": free,
                    "memory": mem,
                    "capabilities": ["git:cloneable"],
                    "runners": ["acp", "deterministic"],
                    "repos": [REPO],
                    "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1", "git-clone-on-demand-v1"]
                })),
            )
            .await;
            assert_eq!(s, 200, "{resp}");
        }
    };

    // 1. Air is healthy (free_pct=65, avail_gib=6.0, pressure_level=1, gate_tripped=false):
    //    Pro yields via tier_yield and the Trail Rule hold detail records Air's memory metrics.
    send_hb(
        &air_tok,
        "laptop-air",
        4,
        4,
        json!({
            "total_gib": 16.0,
            "avail_gib": 6.0,
            "free_pct": 65.0,
            "pressure_level": 1,
            "gate_tripped": false,
            "startup_reserved_gib": 0.0
        }),
    )
    .await;
    send_hb(
        &pro_tok,
        "laptop-pro",
        12,
        12,
        json!({
            "total_gib": 48.0,
            "avail_gib": 24.0,
            "free_pct": 75.0,
            "pressure_level": 1,
            "gate_tripped": false,
            "startup_reserved_gib": 0.0
        }),
    )
    .await;

    let t1 = t.task(WORKER, "mem-spill", "Memory spillover task 1").await;
    let (s, c_yield) = claim_as(&t, &pro_tok, default_claim_body("laptop-pro", 12, &[REPO])).await;
    assert_eq!(s, 200, "{c_yield}");
    assert!(
        c_yield["claimed"].as_array().unwrap().is_empty(),
        "{c_yield}"
    );
    let ty_hold = c_yield["holds_summary"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["reason"] == "tier_yield")
        .unwrap_or_else(|| panic!("expected tier_yield hold summary: {c_yield}"));
    let ty_detail = ty_hold["detail"].as_str().unwrap();
    assert!(
        ty_detail.contains("free_pct=65%")
            && ty_detail.contains("avail_gib=6.00")
            && ty_detail.contains("pressure_level=1"),
        "tier_yield Trail Rule hold must include free_pct, avail_gib, and pressure_level: {ty_detail}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE task_id = '{t1}' AND reason = 'tier_yield' \
             AND detail LIKE '%free_pct=65%%' AND detail LIKE '%avail_gib=6.00%' AND detail LIKE '%pressure_level=1%'"
        )),
        1,
        "persisted scheduler_holds row must include memory metrics"
    );

    // 2. Air reports pressure_level=2 (even while still reporting free_units=4 and gate_tripped=false):
    //    server treats Air as immediately saturated -> Pro claims t1 at t + 0s (0s spillover)
    //    and records tier_spillover memory metrics on the run_created Trail Rule event!
    send_hb(
        &air_tok,
        "laptop-air",
        4,
        4,
        json!({
            "total_gib": 16.0,
            "avail_gib": 2.2,
            "free_pct": 18.0,
            "pressure_level": 2,
            "gate_tripped": false,
            "startup_reserved_gib": 2.0
        }),
    )
    .await;

    let (s, c_spill1) = claim_as(&t, &pro_tok, default_claim_body("laptop-pro", 12, &[REPO])).await;
    assert_eq!(s, 200, "{c_spill1}");
    assert_eq!(
        c_spill1["claimed"][0]["task_id"], t1,
        "Pro must claim immediately (0s spillover) when higher-tier Air has pressure_level >= 2: {c_spill1}"
    );
    let run1_id = c_spill1["claimed"][0]["run"]["id"].as_str().unwrap();
    let events1 = t.ok("GET", "/v1/events?since=0", None, None).await;
    let ev1_payload = events1["events"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "run_created" && e["task"] == t1)
        .expect("run_created Trail Rule event for t1")["payload"]
        .clone();
    assert_eq!(ev1_payload["run_id"], run1_id);
    assert_eq!(ev1_payload["tier_spillover"][0]["device"], "laptop-air");
    assert_eq!(
        ev1_payload["tier_spillover"][0]["reason"],
        "memory_pressure"
    );
    assert_eq!(ev1_payload["tier_spillover"][0]["free_pct"], 18.0);
    assert_eq!(ev1_payload["tier_spillover"][0]["avail_gib"], 2.2);
    assert_eq!(ev1_payload["tier_spillover"][0]["pressure_level"], 2);

    // 3. Air recovers via heartbeat, then trips its hard gate via POST /v1/dispatch/claim
    //    (gate_tripped=true, pressure_level=1, avail_gib=1.9, free_units=0). Server persists
    //    that memory snapshot and Pro immediately spills over on t2 at t + 0s!
    send_hb(
        &air_tok,
        "laptop-air",
        4,
        4,
        json!({
            "total_gib": 16.0,
            "avail_gib": 6.0,
            "free_pct": 60.0,
            "pressure_level": 1,
            "gate_tripped": false
        }),
    )
    .await;
    let (s, air_claim) = claim_as(
        &t,
        &air_tok,
        json!({
            "device": "laptop-air",
            "free_units": 0,
            "memory": {
                "total_gib": 16.0,
                "avail_gib": 1.9,
                "free_pct": 16.0,
                "pressure_level": 1,
                "gate_tripped": true
            },
            "runners": ["deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["housekeeping"],
            "max_claims": 1
        }),
    )
    .await;
    assert_eq!(s, 200, "{air_claim}");

    let t2 = t.task(WORKER, "mem-spill", "Memory spillover task 2").await;
    let (s, c_spill2) = claim_as(&t, &pro_tok, default_claim_body("laptop-pro", 10, &[REPO])).await;
    assert_eq!(s, 200, "{c_spill2}");
    assert_eq!(
        c_spill2["claimed"][0]["task_id"], t2,
        "Pro must spill over immediately when higher-tier Air reported gate_tripped=true: {c_spill2}"
    );
    let events2 = t.ok("GET", "/v1/events?since=0", None, None).await;
    let ev2_payload = events2["events"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "run_created" && e["task"] == t2)
        .expect("run_created Trail Rule event for t2")["payload"]
        .clone();
    assert_eq!(
        ev2_payload["tier_spillover"][0]["reason"],
        "memory_pressure"
    );
    assert_eq!(ev2_payload["tier_spillover"][0]["gate_tripped"], true);
    assert_eq!(ev2_payload["tier_spillover"][0]["avail_gib"], 1.9);
    assert_eq!(ev2_payload["tier_spillover"][0]["free_pct"], 16.0);
}

#[tokio::test]
async fn memory_gate_tripped_claim_exempts_deterministic_control_runs_and_blocks_llm() {
    let t = T::new();
    let air_tok = create_device(&t, "laptop-air").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "mem-det", &[REPO], 4).await;

    assert_eq!(
        send_as(
            &t,
            &air_tok,
            "PUT",
            "/v1/devices/laptop-air/heartbeat",
            None,
            Some(json!({
                "os": "macos",
                "arch": "arm64",
                "capacity": { "weight_units": 8, "mem_gib": 16, "cpu_cores": 8 },
                "free_units": 0,
                "memory": {
                    "total_gib": 16.0,
                    "avail_gib": 1.7,
                    "free_pct": 14.0,
                    "pressure_level": 2,
                    "gate_tripped": true
                },
                "capabilities": ["git:cloneable"],
                "runners": ["acp", "deterministic"],
                "repos": [REPO],
                "protocol_features": ["v1-json", "runs-v1", "dispatch-claim-v1"]
            })),
        )
        .await
        .0,
        200
    );

    // Ready LLM worker task + ready deterministic housekeeping (answered ask on a gone asker).
    const GONE_ASKER: &str = "claude:gone-asker";
    t.register(GONE_ASKER, Some(REPO), None).await;
    let llm_task = t.task(WORKER, "mem-det", "LLM worker task").await;
    let hk_task = t.task(WORKER, "mem-det", "Answered ask task").await;
    assert_eq!(t.claim(GONE_ASKER, &hk_task).await.0, 200);
    assert_eq!(
        t.patch(
            GONE_ASKER,
            &hk_task,
            json!({ "status": "blocked", "blocked_reason": "waiting on user" }),
        )
        .await
        .0,
        200
    );
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(GONE_ASKER),
            Some(json!({
                "board": "mem-det",
                "task": hk_task,
                "agent": GONE_ASKER,
                "kind": "decision",
                "question": "Pick option?",
                "options": ["A", "B"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    assert_eq!(
        t.as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "A" })),
        )
        .await
        .0
        .as_u16(),
        200
    );
    t.ok(
        "POST",
        &format!("/v1/agents/{GONE_ASKER}/state"),
        Some(GONE_ASKER),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;

    // Claiming with free_units=0 and gate_tripped=true must block the LLM worker (Capacity)
    // while still granting the deterministic Housekeeping control run.
    let (s, resp) = claim_as(
        &t,
        &air_tok,
        json!({
            "device": "laptop-air",
            "free_units": 0,
            "memory": {
                "total_gib": 16.0,
                "avail_gib": 1.7,
                "free_pct": 14.0,
                "pressure_level": 2,
                "gate_tripped": true
            },
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker", "housekeeping"],
            "max_claims": 2
        }),
    )
    .await;
    assert_eq!(s, 200, "{resp}");
    let claimed = resp["claimed"].as_array().unwrap();
    assert_eq!(
        claimed.len(),
        1,
        "expected only deterministic control run: {resp}"
    );
    assert_eq!(claimed[0]["run"]["kind"], "housekeeping");
    assert_eq!(claimed[0]["task_id"], hk_task);
    assert!(
        resp["holds_summary"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["reason"] == "capacity"),
        "LLM worker {llm_task} must be held on capacity when gate_tripped clamps free_units=0: {resp}"
    );
}
