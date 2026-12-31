//! Tests for Slice 4.4 (scheduler telemetry and pathology detection):
//! - Migration 0033 (`scheduler_policies`, `scheduler_holds`, `pathology_state`) + `v1-default`
//! - Structured `run_outcomes` recording on terminal transitions, orphan sweeps, and interactive end
//! - Versioned `GET/PUT /v1/scheduler/policy` stamping `policy_version` and altering claim order
//! - `GET /v1/stats/scheduler` percentiles, per-device, per-board, per-policy-version, and holds
//! - All 5 automated pathology signals with injectable clock and cooldown deduplication
//! - Deterministic offline `replay_schedule` simulator against a populated SQLite fixture DB

use board_proto::{ReplayPolicyConfig, SchedulerWeights};
use chrono::TimeDelta;
use serde_json::{Value, json};

use super::{REPO, T};
use crate::{Db, ReplayOptions, replay_schedule};

const WORKER: &str = "t3:worker";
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

async fn heartbeat_device(
    t: &T,
    token: &str,
    name: &str,
    caps: &[&str],
    repos: &[&str],
    units: u32,
) {
    heartbeat_device_with_features(
        t,
        token,
        name,
        caps,
        repos,
        units,
        &["v1-json", "runs-v1", "dispatch-claim-v1"],
    )
    .await;
}

async fn heartbeat_device_with_features(
    t: &T,
    token: &str,
    name: &str,
    caps: &[&str],
    repos: &[&str],
    units: u32,
    features: &[&str],
) {
    let (s, v) = send_as(
        t,
        token,
        "PUT",
        &format!("/v1/devices/{name}/heartbeat"),
        None,
        Some(json!({
            "os": "macos",
            "arch": "arm64",
            "capacity": { "weight_units": units, "mem_gib": 32, "cpu_cores": 10 },
            "free_units": units,
            "capabilities": caps,
            "runners": ["acp", "deterministic", "t3"],
            "repos": repos,
            "protocol_features": features
        })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
}

#[tokio::test]
async fn migration_0033_seeds_v1_default_policy_and_policy_api_alters_claim_order() {
    let t = T::new();

    // 1. `/healthz` advertises `scheduler-telemetry-v1`.
    let health = t.ok("GET", "/healthz", None, None).await;
    let features: Vec<&str> = health["features"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f.as_str().unwrap())
        .collect();
    assert!(
        features.contains(&"scheduler-telemetry-v1"),
        "missing feature flag: {features:?}"
    );

    // 2. Seeded `v1-default` policy is active immediately after migration 0033.
    let active = t.ok("GET", "/v1/scheduler/policy", None, None).await;
    assert_eq!(active["version"], "v1-default");
    assert_eq!(active["active"], true);
    assert_eq!(active["lease_ttl_secs"], 180);
    assert_eq!(active["sticky_grace_secs"], 600);
    assert_eq!(active["weights"]["w_kind"], 100.0);
    assert_eq!(active["weights"]["w_prio"], 30.0);
    assert!(active.get("history").is_none());

    // 3. Validation rejects out-of-bounds weights, TTLs, duplicate versions, missing evidence
    //    notes from non-user callers, and unregistered `X-Board-Agent` headers.
    for bad in [
        json!({ "version": "bad version with spaces", "notes": "e" }),
        json!({ "version": "v1-default", "notes": "e" }),
        json!({ "version": "v-no-notes" }),
        json!({ "version": "v-neg", "weights": { "w_fair": -1.0 }, "notes": "e" }),
        json!({ "version": "v-huge", "weights": { "w_kind": 1001.0 }, "notes": "e" }),
        json!({ "version": "v-short-ttl", "lease_ttl_secs": 5, "notes": "e" }),
        json!({ "version": "v-short-grace", "sticky_grace_secs": 10, "notes": "e" }),
    ] {
        let (code, err, v) = t.fail("PUT", "/v1/scheduler/policy", None, Some(bad)).await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");
    }
    let (code, err, v) = t
        .fail(
            "PUT",
            "/v1/scheduler/policy",
            Some("t3:ghost"),
            Some(json!({ "version": "v-unreg", "notes": "replay evidence" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // 4. Set up two boards (`heavy-user` with recent consumption, `fresh` with 0 consumption).
    t.register(WORKER, Some(REPO), None).await;
    let repo_a = "github.com/example/alpha";
    let repo_b = "github.com/example/beta";
    autopilot_board(&t, "heavy-user", &[repo_a], 4).await;
    autopilot_board(&t, "fresh", &[repo_b], 4).await;

    // Seed recent consumption on `heavy-user` via one completed run.
    let seed = t.task(WORKER, "heavy-user", "Seed work").await;
    let claimed = t
        .ok(
            "POST",
            "/v1/dispatch/claim",
            Some(DISPATCH_MAC),
            Some(json!({
                "device": "mac",
                "free_units": 8,
                "runners": ["acp", "deterministic"],
                "capabilities": ["git:cloneable"],
                "repos": [repo_a, repo_b],
            })),
        )
        .await;
    assert_eq!(claimed["claimed"][0]["task_id"], seed);
    assert_eq!(claimed["claimed"][0]["run"]["policy_version"], "v1-default");
    let seed_run_id = claimed["claimed"][0]["run"]["id"].as_str().unwrap();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{seed_run_id}"),
        Some(DISPATCH_MAC),
        Some(json!({ "state": "running" })),
    )
    .await;
    t.ok(
        "PATCH",
        &format!("/v1/runs/{seed_run_id}"),
        Some(DISPATCH_MAC),
        Some(json!({ "state": "succeeded" })),
    )
    .await;

    // Now create P2 (size xs -> +30 WSJF) on `heavy-user` and P2 (size m -> +10 WSJF) on `fresh`.
    // Under `v1-default` (w_fair=12): heavy-user (+30 - 12 = +18) beats fresh (+10).
    // Under `v2-fair-first` (w_fair=100): fresh (+10) beats heavy-user (+30 - 100 = -70),
    // while strict priority bands keep P1 always above P2/P3!
    let heavy_p2 = t
        .task_with(
            WORKER,
            json!({ "board": "heavy-user", "title": "Heavy board P2", "priority": "p2", "size": "xs" }),
        )
        .await;
    let fresh_p2 = t
        .task_with(
            WORKER,
            json!({ "board": "fresh", "title": "Fresh board P2", "priority": "p2", "size": "m" }),
        )
        .await;

    // Activate `v2-fair-first` where `w_fair = 100.0` overwhelms `w_prio = 30.0`, and custom
    // lease_ttl_secs = 240.
    let seq_before = t.ok("GET", "/v1/events?limit=1", None, None).await["next_since"]
        .as_i64()
        .unwrap();
    t.advance(TimeDelta::seconds(10));
    let updated = t
        .ok(
            "PUT",
            "/v1/scheduler/policy",
            Some(WORKER),
            Some(json!({
                "version": "v2-fair-first",
                "weights": {
                    "w_kind": 100.0,
                    "w_prio": 30.0,
                    "w_rank": 10.0,
                    "w_age": 16.0,
                    "w_fair": 100.0,
                    "w_loc": 8.0,
                    "w_pref": 1.0,
                    "w_backfill": 6.0
                },
                "lease_ttl_secs": 240,
                "sticky_grace_secs": 900,
                "notes": "Boost fair-share penalty to prevent heavy-board dominance"
            })),
        )
        .await;
    assert_eq!(updated["version"], "v2-fair-first");
    assert_eq!(updated["active"], true);
    assert_eq!(updated["lease_ttl_secs"], 240);
    assert_eq!(updated["sticky_grace_secs"], 900);
    assert_eq!(updated["created_by"], WORKER);

    // Trail Rule event recorded!
    let ev_types = t.event_types(seq_before).await;
    assert!(
        ev_types.contains(&"scheduler_policy_updated".to_owned()),
        "{ev_types:?}"
    );

    // `?history=true` returns both versions with only `v2-fair-first` active.
    let hist = t
        .ok("GET", "/v1/scheduler/policy?history=true", None, None)
        .await;
    assert_eq!(hist["version"], "v2-fair-first");
    let history = hist["history"].as_array().unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0]["version"], "v2-fair-first");
    assert_eq!(history[0]["active"], true);
    assert_eq!(history[1]["version"], "v1-default");
    assert_eq!(history[1]["active"], false);

    // Under `v2-fair-first`, `fresh_p2` now outranks `heavy_p2` within the same priority band!
    let claim2 = t
        .ok(
            "POST",
            "/v1/dispatch/claim",
            Some(DISPATCH_MAC),
            Some(json!({
                "device": "mac",
                "free_units": 8,
                "runners": ["acp", "deterministic"],
                "capabilities": ["git:cloneable"],
                "repos": [repo_a, repo_b],
            })),
        )
        .await;
    assert_eq!(
        claim2["claimed"][0]["task_id"], fresh_p2,
        "v2-fair-first should pick fresh_p2 before {heavy_p2}: {claim2}"
    );
    assert_eq!(
        claim2["claimed"][0]["run"]["policy_version"],
        "v2-fair-first"
    );
    // Lease TTL reflects policy's 240s (4m).
    let leased_at: chrono::DateTime<chrono::Utc> = claim2["claimed"][0]["run"]["created_at"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let expires_at: chrono::DateTime<chrono::Utc> = claim2["claimed"][0]["run"]["lease_expires_at"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!((expires_at - leased_at).num_seconds(), 240);

    // Explicit `POST /v1/runs` and `queued -> leased` transitions also inherit the active
    // policy's 240s lease TTL when `lease_ttl_secs` is omitted.
    let direct_run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "fresh",
                "kind": "worker",
                "device": "mac",
                "runner": "acp"
            })),
        )
        .await;
    let d_created: chrono::DateTime<chrono::Utc> =
        direct_run["created_at"].as_str().unwrap().parse().unwrap();
    let d_exp: chrono::DateTime<chrono::Utc> = direct_run["lease_expires_at"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!((d_exp - d_created).num_seconds(), 240);

    let queued_run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(DISPATCH_MAC),
            Some(json!({
                "board": "fresh",
                "kind": "command",
                "device": "mac",
                "runner": "acp",
                "state": "queued"
            })),
        )
        .await;
    let qid = queued_run["id"].as_str().unwrap();
    t.advance(TimeDelta::seconds(5));
    let leased_q = t
        .ok(
            "PATCH",
            &format!("/v1/runs/{qid}"),
            Some(DISPATCH_MAC),
            Some(json!({ "state": "leased" })),
        )
        .await;
    let q_exp: chrono::DateTime<chrono::Utc> = leased_q["lease_expires_at"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!((q_exp - t.state.now()).num_seconds(), 240);

    // Non-user device token (without X-Board-Agent) attributes `created_by` to the device
    // name (never `"user"`), while `--user` attributes `"user"` and needs no `notes`.
    let dev_pol = t
        .ok(
            "PUT",
            "/v1/scheduler/policy",
            None,
            Some(json!({ "version": "v3-dev", "notes": "device-attributed tuning" })),
        )
        .await;
    assert_eq!(dev_pol["created_by"], "mac");

    let (us, user_pol) = t
        .as_user(
            "PUT",
            "/v1/scheduler/policy",
            Some(json!({ "version": "v4-user" })),
        )
        .await;
    assert_eq!(us.as_u16(), 200, "{user_pol}");
    assert_eq!(user_pol["created_by"], "user");
}

#[tokio::test]
async fn run_outcomes_recorded_on_terminal_transitions_sweep_orphans_and_interactive_end() {
    let t = T::new();
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "factory", &[REPO], 2).await;

    // 1. Create a task at T0, wait 60s, claim via dispatch, wait 15s, start running, wait 120s, succeed.
    let task_id = t
        .task_with(
            WORKER,
            json!({ "board": "factory", "title": "Instrumented task", "weight": "heavy" }),
        )
        .await;
    t.advance(TimeDelta::seconds(60));
    let claim = t
        .ok(
            "POST",
            "/v1/dispatch/claim",
            Some(DISPATCH_MAC),
            Some(json!({
                "device": "mac",
                "free_units": 8,
                "runners": ["acp"],
                "capabilities": ["git:cloneable"],
                "repos": [REPO]
            })),
        )
        .await;
    let run1 = claim["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(claim["claimed"][0]["run"]["cost_units"], 4);

    // Let run1 orphan via `sweep_runs()` after lease expiry (181s) -> must record run_outcomes!
    t.advance(TimeDelta::seconds(181));
    assert_eq!(t.sweep_runs(), 1);
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM run_outcomes WHERE run_id = '{run1}' AND terminal_state = 'orphaned' AND ready_to_leased_secs = 60"
        )),
        1
    );

    // 2. Retry the same task -> claim run2, start after 15s, succeed after 120s with caller outcome JSON.
    t.advance(TimeDelta::seconds(20));
    let claim2 = t
        .ok(
            "POST",
            "/v1/dispatch/claim",
            Some(DISPATCH_MAC),
            Some(json!({
                "device": "mac",
                "free_units": 8,
                "runners": ["acp"],
                "capabilities": ["git:cloneable"],
                "repos": [REPO]
            })),
        )
        .await;
    let run2 = claim2["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(claim2["claimed"][0]["task_id"], task_id);

    t.advance(TimeDelta::seconds(15));
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run2}"),
        Some(DISPATCH_MAC),
        Some(json!({ "state": "running" })),
    )
    .await;

    t.advance(TimeDelta::seconds(120));
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run2}"),
        Some(DISPATCH_MAC),
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "quota_bucket": "antigravity:default",
                "tokens_in": 12000,
                "tokens_out": 3400,
                "warm_cache_hit": true,
                "ci_runs_before_merge": 2,
                "review_rounds": 1,
                "first_pass_merge": true,
                "conflict_wait_secs": 30
            }
        })),
    )
    .await;

    // Verify exact computed run_outcomes fields:
    // - ready_to_leased_secs = 20s (time since run1 orphaned, not original task creation!)
    // - 4 units * 120s / 60s = 8.0 wum; orphan_count=1, retry_count=1.
    let (r2l, l2r, rsecs, cwait, wum, orph, retry, fpm, wch, bucket): (
        i64,
        i64,
        i64,
        i64,
        f64,
        i64,
        i64,
        i64,
        i64,
        String,
    ) = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            Ok(cx.db.query_row(
                "SELECT ready_to_leased_secs, leased_to_running_secs, running_secs, conflict_wait_secs, \
                        weight_unit_minutes, orphan_count, retry_count, first_pass_merge, \
                        warm_cache_hit, quota_bucket \
                 FROM run_outcomes WHERE run_id = ?1",
                [&run2],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                        r.get(9)?,
                    ))
                },
            )?)
        })
        .unwrap();
    assert_eq!(r2l, 20);
    assert_eq!(l2r, 15);
    assert_eq!(rsecs, 120);
    assert_eq!(cwait, 30);
    assert!((wum - 8.0).abs() < 1e-6, "expected 8.0 wum, got {wum}");
    assert_eq!((orph, retry), (1, 1));
    assert_eq!((fpm, wch), (1, 1));
    assert_eq!(bucket, "antigravity:default");

    // 3. Post-terminal outcome patch updates `run_outcomes` idempotently.
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run2}"),
        Some(DISPATCH_MAC),
        Some(json!({
            "outcome": {
                "quota_bucket": "antigravity:default",
                "ci_runs_before_merge": 3,
                "first_pass_merge": false
            }
        })),
    )
    .await;
    assert_eq!(
        t.count(&format!(
            "SELECT ci_runs_before_merge FROM run_outcomes WHERE run_id = '{run2}'"
        )),
        3
    );
    assert_eq!(
        t.count(&format!(
            "SELECT first_pass_merge FROM run_outcomes WHERE run_id = '{run2}'"
        )),
        0
    );

    // 4. Interactive session end also records a `run_outcomes` row!
    t.advance(TimeDelta::seconds(90));
    t.ok(
        "POST",
        &format!("/v1/agents/{WORKER}/state"),
        Some(WORKER),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;
    assert_eq!(
        t.count("SELECT COUNT(*) FROM run_outcomes WHERE kind = 'interactive' AND terminal_state = 'succeeded'"),
        1
    );
}

#[tokio::test]
async fn scheduler_stats_aggregates_percentiles_devices_boards_holds_and_policy_cohorts() {
    let t = T::new();
    let pro_tok = create_device(&t, "mac-pro").await;
    let air_tok = create_device(&t, "mac-air").await;
    t.register(WORKER, Some(REPO), None).await;

    let repo_a = "github.com/example/a";
    let repo_b = "github.com/example/b";
    autopilot_board(&t, "alpha", &[repo_a], 4).await;
    autopilot_board(&t, "beta", &[repo_b], 4).await;

    heartbeat_device(
        &t,
        &pro_tok,
        "mac-pro",
        &["git:cloneable"],
        &[repo_a, repo_b],
        12,
    )
    .await;
    heartbeat_device(&t, &air_tok, "mac-air", &["git:cloneable"], &[repo_b], 8).await;

    // Run 1 on alpha under `v1-default` via mac-pro (2u, 60s -> 2.0 wum, wait 10s).
    let _t1 = t.task(WORKER, "alpha", "Alpha 1").await;
    t.advance(TimeDelta::seconds(10));
    let (_, c1) = send_as(
        &t,
        &pro_tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [repo_a, repo_b]
        })),
    )
    .await;
    let r1 = c1["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    t.advance(TimeDelta::seconds(5));
    send_as(
        &t,
        &pro_tok,
        "PATCH",
        &format!("/v1/runs/{r1}"),
        None,
        Some(json!({ "state": "running" })),
    )
    .await;
    t.advance(TimeDelta::seconds(60));
    send_as(
        &t,
        &pro_tok,
        "PATCH",
        &format!("/v1/runs/{r1}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "warm_cache_hit": true,
                "first_pass_merge": true,
                "ci_runs_before_merge": 1,
                "review_rounds": 1
            }
        })),
    )
    .await;

    // Switch to `v2-tuned` policy!
    t.ok(
        "PUT",
        "/v1/scheduler/policy",
        None,
        Some(json!({ "version": "v2-tuned", "notes": "A/B cohort" })),
    )
    .await;

    // Run 2 on beta under `v2-tuned` via mac-air (2u, 180s -> 6.0 wum, wait 30s).
    let _t2 = t.task(WORKER, "beta", "Beta 1").await;
    t.advance(TimeDelta::seconds(30));
    let (_, c2) = send_as(
        &t,
        &air_tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "mac-air",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [repo_b]
        })),
    )
    .await;
    let r2 = c2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    t.advance(TimeDelta::seconds(10));
    send_as(
        &t,
        &air_tok,
        "PATCH",
        &format!("/v1/runs/{r2}"),
        None,
        Some(json!({ "state": "running" })),
    )
    .await;
    t.advance(TimeDelta::seconds(180));
    send_as(
        &t,
        &air_tok,
        "PATCH",
        &format!("/v1/runs/{r2}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "warm_cache_hit": false,
                "first_pass_merge": false,
                "ci_runs_before_merge": 3,
                "review_rounds": 2
            }
        })),
    )
    .await;

    // Induce a `requires` hold on `beta` and confirm hourly deduplication in `scheduler_holds`.
    let _gpu_task = t
        .task_with(
            WORKER,
            json!({ "board": "beta", "title": "Needs GPU", "requires": ["tool:gpu"] }),
        )
        .await;
    for _ in 0..2 {
        let (s, resp) = send_as(
            &t,
            &pro_tok,
            "POST",
            "/v1/dispatch/claim",
            None,
            Some(json!({
                "device": "mac-pro",
                "free_units": 8,
                "runners": ["acp"],
                "capabilities": ["git:cloneable"],
                "repos": [repo_a, repo_b]
            })),
        )
        .await;
        assert_eq!(s, 200);
        assert_eq!(resp["holds_summary"][0]["reason"], "requires");
    }
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduler_holds WHERE reason = 'requires'"),
        1,
        "second hold within 1h must be deduplicated"
    );

    // Refresh only mac-pro so mac-pro is `online` and mac-air is `stale`.
    heartbeat_device(
        &t,
        &pro_tok,
        "mac-pro",
        &["git:cloneable"],
        &[repo_a, repo_b],
        12,
    )
    .await;

    // Query `GET /v1/stats/scheduler?days=7`.
    let stats = t.ok("GET", "/v1/stats/scheduler?days=7", None, None).await;
    assert_eq!(stats["days"], 7);
    assert_eq!(stats["runs_total"], 2, "{stats}");
    assert_eq!(stats["runs_by_kind"]["worker"], 2);
    assert_eq!(stats["runs_by_terminal_state"]["succeeded"], 2);
    assert_eq!(stats["orphan_rate"], 0.0);
    assert_eq!(stats["first_pass_merge_rate"], 0.5);
    assert_eq!(stats["warm_cache_hit_rate"], 0.5);
    assert_eq!(stats["avg_ci_runs_before_merge"], 2.0);
    assert_eq!(stats["avg_review_rounds"], 1.5);
    assert_eq!(stats["ready_to_leased_secs"]["count"], 2);
    assert_eq!(stats["ready_to_leased_secs"]["p50"], 20.0);
    assert_eq!(stats["ready_to_leased_secs"]["p90"], 30.0);
    assert!((stats["total_weight_unit_minutes"].as_f64().unwrap() - 8.0).abs() < 1e-6);
    assert_eq!(stats["holds_by_reason"]["requires"], 1);

    // Per-device includes live statuses.
    let devs = stats["per_device"].as_array().unwrap();
    let pro_row = devs.iter().find(|d| d["device"] == "mac-pro").unwrap();
    let air_row = devs.iter().find(|d| d["device"] == "mac-air").unwrap();
    assert_eq!(pro_row["status"], "online");
    assert_eq!(pro_row["runs"], 1);
    assert_eq!(air_row["status"], "stale");
    assert_eq!(air_row["runs"], 1);

    // Per-board fair share: alpha = 2/8 (25%), beta = 6/8 (75%) + requires hold on beta.
    let boards = stats["per_board"].as_array().unwrap();
    let alpha_row = boards.iter().find(|b| b["board"] == "alpha").unwrap();
    let beta_row = boards.iter().find(|b| b["board"] == "beta").unwrap();
    assert!((alpha_row["fair_share_percent"].as_f64().unwrap() - 25.0).abs() < 1e-6);
    assert!((beta_row["fair_share_percent"].as_f64().unwrap() - 75.0).abs() < 1e-6);
    assert_eq!(beta_row["holds_by_reason"]["requires"], 1);

    // Per-policy-version cohort comparison!
    let policies = stats["per_policy_version"].as_array().unwrap();
    assert_eq!(policies.len(), 2);
    let v1 = policies
        .iter()
        .find(|p| p["policy_version"] == "v1-default")
        .unwrap();
    let v2 = policies
        .iter()
        .find(|p| p["policy_version"] == "v2-tuned")
        .unwrap();
    assert_eq!(v1["runs"], 1);
    assert_eq!(v1["first_pass_merge_rate"], 1.0);
    assert_eq!(v2["runs"], 1);
    assert_eq!(v2["first_pass_merge_rate"], 0.0);

    // Filtered query by `policy_version=v2-tuned` and `board=beta` includes v2 holds,
    // while `policy_version=v1-default` does NOT leak v2's `requires` hold or `beta` board.
    let filtered = t
        .ok(
            "GET",
            "/v1/stats/scheduler?days=7&board=beta&policy_version=v2-tuned",
            None,
            None,
        )
        .await;
    assert_eq!(filtered["runs_total"], 1);
    assert_eq!(filtered["board"], "beta");
    assert_eq!(filtered["policy_version"], "v2-tuned");
    assert_eq!(filtered["holds_by_reason"]["requires"], 1);

    let v1_only = t
        .ok(
            "GET",
            "/v1/stats/scheduler?days=7&policy_version=v1-default",
            None,
            None,
        )
        .await;
    assert_eq!(v1_only["runs_total"], 1);
    assert_eq!(
        v1_only["holds_by_reason"].as_object().unwrap().len(),
        0,
        "v2-tuned holds must not leak into v1-default cohort: {v1_only}"
    );
    assert_eq!(
        v1_only["per_board"].as_array().unwrap().len(),
        1,
        "only alpha ran under v1-default: {v1_only}"
    );

    // Validation rejects out-of-range days.
    let (code, err, _) = t
        .fail("GET", "/v1/stats/scheduler?days=0", None, None)
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"));

    // Advancing 36 days and pruning clears old `scheduler_holds`.
    t.advance(TimeDelta::days(36));
    assert!(t.prune_signals() >= 1);
    assert_eq!(t.count("SELECT COUNT(*) FROM scheduler_holds"), 0);
}

#[tokio::test]
async fn automated_pathology_signals_detect_and_deduplicate_all_five_conditions() {
    let t = T::new();
    let runner_tok = create_device(&t, "runner-a").await;
    let flaky_tok = create_device(&t, "flaky-box").await;
    let broken_tok = create_device(&t, "broken-box").await;
    t.register(WORKER, Some(REPO), None).await;

    let repo_u = "github.com/example/unsched";
    let repo_s = "github.com/example/starved";
    let repo_b = "github.com/example/busy";
    autopilot_board(&t, "unsched", &[repo_u], 2).await;
    autopilot_board(&t, "starved", &[repo_s], 2).await;
    autopilot_board(&t, "busy", &[repo_b], 2).await;

    heartbeat_device(
        &t,
        &runner_tok,
        "runner-a",
        &["os:linux", "git:cloneable"],
        &[repo_u, repo_s, repo_b],
        8,
    )
    .await;

    // -------------------------------------------------------------------------
    // 1. `signal:scheduler:unschedulable` (requires tool:gpu, no device has it)
    // -------------------------------------------------------------------------
    let gpu_task = t
        .task_with(
            WORKER,
            json!({ "board": "unsched", "title": "GPU training", "requires": ["tool:gpu"] }),
        )
        .await;
    // Initial sweep at T=0 observes `gpu_task` as unschedulable (starts timer, does not fire).
    let s0 = t.sweep_pathologies();
    assert!(s0.filed.is_empty(), "should not fire at T0: {s0:?}");

    // At +30m (< 1h): must NOT fire yet.
    t.advance(TimeDelta::minutes(30));
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-a",
        &["os:linux", "git:cloneable"],
        &[repo_u, repo_s, repo_b],
        8,
    )
    .await;
    let s1 = t.sweep_pathologies();
    assert!(s1.filed.is_empty(), "should not fire at 30m: {s1:?}");

    // At +65m (> 1h): fires `signal:scheduler:unschedulable:<gpu_task>`!
    t.advance(TimeDelta::minutes(35));
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-a",
        &["os:linux", "git:cloneable"],
        &[repo_u, repo_s, repo_b],
        8,
    )
    .await;
    let s2 = t.sweep_pathologies();
    assert_eq!(s2.filed.len(), 1, "{s2:?}");
    let unsched_sig = format!("signal:scheduler:unschedulable:{gpu_task}");
    let fb_items = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await;
    let unsched_item = fb_items
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["feedback"]["signature"] == unsched_sig)
        .expect("unschedulable signal filed");
    assert_eq!(unsched_item["feedback"]["source"], "signal");
    assert_eq!(unsched_item["feedback"]["about"], "scheduler");
    assert_eq!(unsched_item["feedback"]["reports"], 1);

    // Sweeping again 5m later skips via cooldown (no alert storm!).
    t.advance(TimeDelta::minutes(5));
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-a",
        &["os:linux", "git:cloneable"],
        &[repo_u, repo_s, repo_b],
        8,
    )
    .await;
    let s3 = t.sweep_pathologies();
    assert!(s3.filed.is_empty() && s3.updated.is_empty());
    assert!(s3.skipped_cooldown >= 1);

    // Even if a matching GPU device flaps online for a sweep during cooldown, `last_filed_at`
    // is preserved and `first_seen_at` resets so removing GPU does not immediately re-fire!
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-a",
        &["os:linux", "git:cloneable", "tool:gpu"],
        &[repo_u, repo_s, repo_b],
        8,
    )
    .await;
    let s_flap_on = t.sweep_pathologies();
    assert!(s_flap_on.filed.is_empty() && s_flap_on.updated.is_empty());
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-a",
        &["os:linux", "git:cloneable"],
        &[repo_u, repo_s, repo_b],
        8,
    )
    .await;
    // First sweep after losing GPU restarts consecutive timer (`first_seen_at = now`).
    let s_flap_off = t.sweep_pathologies();
    assert!(s_flap_off.filed.is_empty() && s_flap_off.updated.is_empty());

    // Sweeping 65m later (> threshold AND > cooldown) updates the SAME live item (reports -> 2)!
    t.advance(TimeDelta::minutes(65));
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-a",
        &["os:linux", "git:cloneable"],
        &[repo_u, repo_s, repo_b],
        8,
    )
    .await;
    let s4 = t.sweep_pathologies();
    assert!(s4.filed.is_empty());
    assert_eq!(s4.updated.len(), 1);
    let fb_after = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await;
    let matching: Vec<&Value> = fb_after
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["feedback"]["signature"] == unsched_sig)
        .collect();
    assert_eq!(matching.len(), 1, "must deduplicate onto one live item");
    assert_eq!(matching[0]["feedback"]["reports"], 2);

    // -------------------------------------------------------------------------
    // 2. `signal:scheduler:starvation` (board `starved` waits > 6h while `busy` runs;
    //    `unsched` and a board at its `parallel_tasks` cap must NOT trigger starvation!)
    // -------------------------------------------------------------------------
    autopilot_board(&t, "capped", &[repo_b], 1).await;
    let capped_doing = t.task(WORKER, "capped", "Long running work").await;
    assert_eq!(t.claim(WORKER, &capped_doing).await.0, 200);
    let _capped_waiting = t.task(WORKER, "capped", "Queued behind parallel=1").await;

    let _starved_task = t.task(WORKER, "starved", "Waiting silently").await;
    let busy_task = t.task(WORKER, "busy", "Active work").await;
    t.advance(TimeDelta::hours(6) + TimeDelta::minutes(5));
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-a",
        &["os:linux", "git:cloneable"],
        &[repo_u, repo_s, repo_b],
        8,
    )
    .await;
    // Record a recent managed run on `busy` inside the 6h window (while `starved` has 0).
    let (s, _) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": busy_task,
            "kind": "worker",
            "device": "runner-a",
            "runner": "acp"
        })),
    )
    .await;
    assert_eq!(s, 200);

    let s_starve = t.sweep_pathologies();
    assert!(
        !s_starve.filed.is_empty(),
        "expected starvation signal: {s_starve:?}"
    );
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:starvation:starved'"
        ),
        1
    );
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:starvation:unsched'"
        ),
        0,
        "unschedulable tasks must not trigger starvation"
    );
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:starvation:capped'"
        ),
        0,
        "boards at their parallel_tasks cap must not trigger starvation"
    );

    // -------------------------------------------------------------------------
    // 3. `signal:scheduler:orphan_storm` (3 orphaned runs on `flaky-box` within 1h)
    // -------------------------------------------------------------------------
    for i in 0..3 {
        let (s, run) = send_as(
            &t,
            &flaky_tok,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "busy",
                "kind": "worker",
                "device": "flaky-box",
                "runner": "acp",
                "title": format!("flaky {i}"),
                "lease_ttl_secs": 30
            })),
        )
        .await;
        assert_eq!(s, 200, "{run}");
        t.advance(TimeDelta::seconds(35));
        assert!(t.sweep_runs() >= 1);
    }
    t.sweep_pathologies();
    assert_eq!(
        t.count("SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:orphan_storm:flaky-box'"),
        1
    );

    // -------------------------------------------------------------------------
    // 4. `signal:scheduler:conflict_hot` (conflict key held >= 30% of active hours
    //    across >= 3 distinct hours with >= 30 holds; a burst in 1 single hour must NOT fire!)
    // -------------------------------------------------------------------------
    autopilot_board(&t, "contended", &[repo_b], 4).await;
    let lock_task = t.task(WORKER, "contended", "Holder").await;
    let burst_key = "repo:github.com/example/burst:merge";
    let (s, _) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": lock_task,
            "kind": "merge",
            "device": "runner-a",
            "runner": "deterministic",
            "conflict_keys": [{ "key": burst_key, "max": 1 }],
            "lease_ttl_secs": 3600
        })),
    )
    .await;
    assert_eq!(s, 200);
    for i in 0..3 {
        let bt = t
            .task_with(
                WORKER,
                json!({
                    "board": "contended",
                    "title": format!("Burst waiter {i}"),
                    "conflict_keys": [{ "key": burst_key, "max": 1 }]
                }),
            )
            .await;
        let _ = bt;
    }
    let (s, _) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [repo_b],
            "supported_kinds": ["worker"]
        })),
    )
    .await;
    assert_eq!(s, 200);
    t.sweep_pathologies();
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:conflict_hot:{burst_key}'"
        )),
        0,
        "3 holds in a single hour must not trigger conflict_hot"
    );

    let hot_key = "repo:github.com/example/busy:merge";
    let (s, _) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": lock_task,
            "kind": "merge",
            "device": "runner-a",
            "runner": "deterministic",
            "conflict_keys": [{ "key": hot_key, "max": 1 }],
            "lease_ttl_secs": 14400
        })),
    )
    .await;
    assert_eq!(s, 200);
    // Attach the same conflict key to 10 waiter tasks and trigger 30 holds across 3 hours.
    for i in 0..10 {
        let wait_task = t
            .task(WORKER, "contended", &format!("Blocked by conflict {i}"))
            .await;
        assert_eq!(
            t.patch(
                WORKER,
                &wait_task,
                json!({ "conflict_keys": [{ "key": hot_key, "max": 1 }] })
            )
            .await
            .0,
            200
        );
    }
    for _ in 0..3 {
        t.advance(TimeDelta::minutes(65));
        let (s, r) = send_as(
            &t,
            &runner_tok,
            "POST",
            "/v1/dispatch/claim",
            None,
            Some(json!({
                "device": "runner-a",
                "free_units": 8,
                "runners": ["acp", "deterministic"],
                "capabilities": ["git:cloneable"],
                "repos": [repo_b],
                "supported_kinds": ["worker"]
            })),
        )
        .await;
        assert_eq!(s, 200, "{r}");
    }
    t.sweep_pathologies();
    let hot_sig = format!("signal:scheduler:conflict_hot:{hot_key}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM feedback WHERE signature = '{hot_sig}'"
        )),
        1
    );

    // -------------------------------------------------------------------------
    // 5. `signal:runner:spawn_fail` (3 fast failures <= 30s on `broken-box:acp`)
    // -------------------------------------------------------------------------
    // First add a slow failure (120s) on `broken-box:t3` -> must NOT trigger spawn_fail!
    for _ in 0..3 {
        let (s, run) = send_as(
            &t,
            &broken_tok,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "busy",
                "kind": "worker",
                "device": "broken-box",
                "runner": "t3",
                "state": "running"
            })),
        )
        .await;
        assert_eq!(s, 200);
        let id = run["id"].as_str().unwrap();
        t.advance(TimeDelta::seconds(90));
        send_as(
            &t,
            &broken_tok,
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "failed", "reason": "test failure" })),
        )
        .await;
    }
    // Now add 3 fast failures (5s) on `broken-box:acp` -> MUST trigger!
    for _ in 0..3 {
        let (s, run) = send_as(
            &t,
            &broken_tok,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "busy",
                "kind": "worker",
                "device": "broken-box",
                "runner": "acp",
                "state": "running"
            })),
        )
        .await;
        assert_eq!(s, 200);
        let id = run["id"].as_str().unwrap();
        t.advance(TimeDelta::seconds(5));
        send_as(
            &t,
            &broken_tok,
            "PATCH",
            &format!("/v1/runs/{id}"),
            None,
            Some(json!({ "state": "failed", "reason": "binary not found" })),
        )
        .await;
    }
    t.sweep_pathologies();
    assert_eq!(
        t.count("SELECT COUNT(*) FROM feedback WHERE signature = 'signal:runner:spawn_fail:broken-box:acp' AND about = 'runner'"),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM feedback WHERE signature = 'signal:runner:spawn_fail:broken-box:t3'"),
        0,
        "slow failures (>30s) must not trigger spawn_fail"
    );
}

#[tokio::test]
async fn deterministic_offline_replay_compares_baseline_and_candidate_policies() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let t = T::over(db, |_| {});

    let pro_tok = create_device(&t, "mac-pro").await;
    let air_tok = create_device(&t, "mac-air").await;
    t.register(WORKER, Some(REPO), None).await;

    let repo_a = "github.com/example/repo-a";
    let repo_b = "github.com/example/repo-b";
    autopilot_board(&t, "alpha", &[repo_a], 2).await;
    autopilot_board(&t, "beta", &[repo_b], 2).await;

    // mac-pro has 6u and repo_a warm; mac-air has 2u and repo_b warm, both advertising
    // `git-clone-on-demand-v1` alongside `git:cloneable` so cross-repo backfill + locality apply.
    let clone_features = &[
        "v1-json",
        "runs-v1",
        "dispatch-claim-v1",
        board_proto::GIT_CLONE_ON_DEMAND_FEATURE,
    ];
    heartbeat_device_with_features(
        &t,
        &pro_tok,
        "mac-pro",
        &["git:cloneable"],
        &[repo_a],
        6,
        clone_features,
    )
    .await;
    heartbeat_device_with_features(
        &t,
        &air_tok,
        "mac-air",
        &["git:cloneable"],
        &[repo_b],
        2,
        clone_features,
    )
    .await;

    // Populate a realistic historical workload: heavy tasks (4u) + light tasks (1u) across both boards.
    for i in 0..4 {
        t.task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": format!("Heavy alpha {i}"),
                "priority": "p1",
                "weight": "heavy"
            }),
        )
        .await;
        t.advance(TimeDelta::seconds(30));
    }
    for i in 0..4 {
        t.task_with(
            WORKER,
            json!({
                "board": "beta",
                "title": format!("Light beta {i}"),
                "priority": "p3",
                "weight": "light"
            }),
        )
        .await;
        t.advance(TimeDelta::seconds(30));
    }

    // Full-drain horizon (+25m) schedules all 8 tasks; also test a tight horizon where
    // capacity is saturated so policy weights genuinely shift `fair_share_gini`!
    let until = t.state.now() + TimeDelta::minutes(25);
    let candidate = ReplayPolicyConfig {
        version: "v2-locality-fair".to_owned(),
        weights: SchedulerWeights {
            w_fair: 80.0,
            w_loc: 50.0,
            w_backfill: 20.0,
            ..SchedulerWeights::default()
        },
        lease_ttl_secs: None,
        sticky_grace_secs: None,
    };

    let run1 = replay_schedule(
        &db_path,
        ReplayOptions {
            since: None,
            until,
            days: 7,
            candidate: Some(candidate.clone()),
        },
    )
    .unwrap();
    let run2 = replay_schedule(
        &db_path,
        ReplayOptions {
            since: None,
            until,
            days: 7,
            candidate: Some(candidate),
        },
    )
    .unwrap();

    // Bit-for-bit deterministic across repeated replays!
    assert_eq!(run1, run2);
    assert_eq!(run1.historical_tasks, 8);
    assert_eq!(run1.baseline.policy_version, "v1-default");
    assert_eq!(run1.baseline.tasks_scheduled, 8);
    assert!(run1.baseline.p50_wait_secs.is_some());
    assert!(run1.baseline.p90_wait_secs.is_some());
    assert!(run1.baseline.locality_hits > 0);
    assert!(run1.baseline.backfill_count > 0);
    let cand = run1.candidate.as_ref().expect("candidate comparison");
    assert_eq!(cand.policy_version, "v2-locality-fair");
    assert_eq!(cand.tasks_scheduled, 8);
    assert!(cand.locality_hits >= run1.baseline.locality_hits);

    // Tight horizon test: on a separate DB with 1 device (2u) and 2 boards in the SAME priority
    // band (`alpha` P2 size=xs [+30 WSJF] vs `beta` P2 size=m [+10 WSJF]), a 7-minute window
    // fits only 2 sequential 5-minute runs:
    // - baseline (w_fair=12): picks alpha twice (30-12=18 > 10) -> beta gets 0 wum (gini = 0.5).
    // - fair-first (w_fair=120): picks alpha once and beta once -> equal wum (gini = 0.0)!
    let dir2 = tempfile::tempdir().unwrap();
    let db2_path = dir2.path().join("tight.db");
    let db2 = Db::open(&db2_path).unwrap();
    let t2 = T::over(db2, |_| {});
    let dev_tok = create_device(&t2, "single-runner").await;
    t2.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t2, "alpha", &[repo_a], 4).await;
    autopilot_board(&t2, "beta", &[repo_b], 4).await;
    heartbeat_device(
        &t2,
        &dev_tok,
        "single-runner",
        &["git:cloneable"],
        &[repo_a, repo_b],
        2,
    )
    .await;
    for i in 0..3 {
        t2.task_with(
            WORKER,
            json!({ "board": "alpha", "title": format!("Alpha P2 {i}"), "priority": "p2", "size": "xs" }),
        )
        .await;
        t2.task_with(
            WORKER,
            json!({ "board": "beta", "title": format!("Beta P2 {i}"), "priority": "p2", "size": "m" }),
        )
        .await;
    }
    let tight_cmp = replay_schedule(
        &db2_path,
        ReplayOptions {
            since: None,
            until: t2.state.now() + TimeDelta::minutes(7),
            days: 1,
            candidate: Some(ReplayPolicyConfig {
                version: "v2-fair-tight".to_owned(),
                weights: SchedulerWeights {
                    w_fair: 120.0,
                    ..SchedulerWeights::default()
                },
                lease_ttl_secs: None,
                sticky_grace_secs: None,
            }),
        },
    )
    .unwrap();
    assert_eq!(tight_cmp.baseline.tasks_scheduled, 2);
    assert!(
        tight_cmp.baseline.fair_share_gini > 0.4,
        "baseline should starve beta in tight window: {:?}",
        tight_cmp.baseline
    );
    let tight_cand = tight_cmp.candidate.as_ref().unwrap();
    assert_eq!(tight_cand.tasks_scheduled, 2);
    assert!(
        tight_cand.fair_share_gini < tight_cmp.baseline.fair_share_gini,
        "fair-first policy must reduce Gini in tight window: baseline={:?} cand={:?}",
        tight_cmp.baseline,
        tight_cand
    );
}

#[tokio::test]
async fn run_outcomes_token_usage_cache_derivation_and_merge_quality_rollups() {
    let t = T::new();
    t.register(WORKER, Some(REPO), None).await;
    t.register("t3:reviewer", Some(REPO), None).await;
    autopilot_board(&t, "alpha", &[REPO], 2).await;

    // 1. Worker run with tokens_in + cached_tokens >= 50% -> derives warm_cache_hit = 1.
    let task1 = t.task(WORKER, "alpha", "First-pass task").await;
    let w1 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task1,
                "kind": "worker",
                "device": "mac",
                "runner": "acp",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.advance(TimeDelta::seconds(30));
    t.ok(
        "PATCH",
        &format!("/v1/runs/{w1}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "tokens_in": 10_000,
                "cached_tokens": 8_000,
                "tokens_out": 500,
                "reasoning_tokens": 150
            }
        })),
    )
    .await;

    // 2. Orphaned review retry on task1 must NOT inflate review_rounds or break first_pass_merge!
    let rev_orph = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task1,
                "kind": "review",
                "device": "mac",
                "runner": "acp",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{rev_orph}"),
        None,
        Some(json!({ "state": "orphaned" })),
    )
    .await;

    // Review run for task1 with cached_tokens < 50% -> derives warm_cache_hit = 0.
    let rev1 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task1,
                "kind": "review",
                "device": "mac",
                "runner": "acp",
                "agent_id": "t3:reviewer",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "POST",
        &format!("/v1/tasks/{task1}/notes"),
        Some("t3:reviewer"),
        Some(
            json!({ "agent": "t3:reviewer", "kind": "decision", "text": "review: pass\npr: none" }),
        ),
    )
    .await;
    t.advance(TimeDelta::seconds(15));
    t.ok(
        "PATCH",
        &format!("/v1/runs/{rev1}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "tokens_in": 10_000,
                "cached_tokens": 4_000,
                "tokens_out": 400
            }
        })),
    )
    .await;

    // 3. Deferred merge run on task1 does NOT record quality rollups.
    let m_def = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task1,
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m_def}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": { "status": "deferred", "reason": "checks pending" }
        })),
    )
    .await;
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM run_outcomes WHERE run_id = '{m_def}' AND first_pass_merge IS NOT NULL"
        )),
        0
    );

    // 4. Actual succeeded merge run on task1 -> review_rounds=1, first_pass_merge=1.
    let m1 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task1,
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m1}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": { "status": "merged_and_done" }
        })),
    )
    .await;

    // 5. Second task with 2 terminal review runs and a `review: fail` note -> review_rounds=2, first_pass_merge=0.
    let task2 = t.task(WORKER, "alpha", "Two-round task").await;
    for note in ["review: fail: missing test", "review: pass\npr: none"] {
        let rev = t
            .ok(
                "POST",
                "/v1/runs",
                None,
                Some(json!({
                    "task_id": task2,
                    "kind": "review",
                    "device": "mac",
                    "runner": "acp",
                    "agent_id": "t3:reviewer",
                    "state": "running"
                })),
            )
            .await["id"]
            .as_str()
            .unwrap()
            .to_owned();
        t.ok(
            "POST",
            &format!("/v1/tasks/{task2}/notes"),
            Some("t3:reviewer"),
            Some(json!({ "agent": "t3:reviewer", "kind": "decision", "text": note })),
        )
        .await;
        t.ok(
            "PATCH",
            &format!("/v1/runs/{rev}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await;
    }
    let m2 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task2,
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m2}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;

    // Verify `GET /v1/stats/scheduler` aggregates both token rollups and quality rollups accurately.
    let stats: board_proto::SchedulerStats =
        serde_json::from_value(t.ok("GET", "/v1/stats/scheduler?days=7", None, None).await)
            .unwrap();
    assert_eq!(stats.runs_with_tokens, 2);
    assert_eq!(stats.tokens_in_total, Some(20_000));
    assert_eq!(stats.cached_tokens_total, Some(12_000));
    assert_eq!(stats.tokens_out_total, Some(900));
    assert_eq!(stats.reasoning_tokens_total, Some(150));
    assert!((stats.token_cache_hit_rate.unwrap() - 0.6).abs() < 1e-6);
    assert!((stats.warm_cache_hit_rate.unwrap() - 0.5).abs() < 1e-6);
    assert!((stats.first_pass_merge_rate.unwrap() - 0.5).abs() < 1e-6);
    assert!((stats.avg_review_rounds.unwrap() - 1.5).abs() < 1e-6);
    assert_eq!(stats.tokens_by_kind["worker"].runs, 1);
    assert_eq!(stats.tokens_by_kind["worker"].tokens_in, 10_000);
    assert_eq!(stats.tokens_by_kind["worker"].cached_tokens, 8_000);
    assert_eq!(stats.tokens_by_kind["worker"].reasoning_tokens, 150);
    assert!((stats.tokens_by_kind["worker"].cache_hit_rate.unwrap() - 0.8).abs() < 1e-6);
    assert_eq!(stats.tokens_by_kind["review"].runs, 1);
    assert_eq!(stats.tokens_by_kind["review"].cached_tokens, 4_000);
    assert!((stats.tokens_by_kind["review"].cache_hit_rate.unwrap() - 0.4).abs() < 1e-6);

    // A board whose runs report only `tokens_in`/`tokens_out` leaves `cached_tokens_total`
    // and `reasoning_tokens_total` as `None` (not misleading `Some(0)`).
    autopilot_board(&t, "nocache", &[REPO], 1).await;
    let nc_task = t.task(WORKER, "nocache", "No-cache-field task").await;
    let nc_run = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": nc_task,
                "kind": "worker",
                "device": "mac",
                "runner": "acp",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{nc_run}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": { "tokens_in": 5_000, "tokens_out": 200 }
        })),
    )
    .await;
    let nc_stats: board_proto::SchedulerStats = serde_json::from_value(
        t.ok(
            "GET",
            "/v1/stats/scheduler?days=7&board=nocache",
            None,
            None,
        )
        .await,
    )
    .unwrap();
    assert_eq!(nc_stats.runs_with_tokens, 1);
    assert_eq!(nc_stats.tokens_in_total, Some(5_000));
    assert_eq!(nc_stats.tokens_out_total, Some(200));
    assert_eq!(nc_stats.cached_tokens_total, None);
    assert_eq!(nc_stats.reasoning_tokens_total, None);
    assert_eq!(nc_stats.token_cache_hit_rate, None);
    assert_eq!(nc_stats.tokens_by_kind["worker"].cache_hit_rate, None);
}

#[tokio::test]
async fn replay_excludes_deterministic_merge_from_conflict_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("merge-replay.db");
    let db = Db::open(&db_path).unwrap();
    let t = T::over(db, |_| {});
    let tok = create_device(&t, "mac-pro").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "alpha", &[REPO], 2).await;
    heartbeat_device(&t, &tok, "mac-pro", &["git:cloneable"], &[REPO], 8).await;

    // Seed 5 simultaneous deterministic `merge` runs on the same repo (sharing `repo:<REPO>:merge` max=1).
    let base_ms = t.state.now().timestamp_millis();
    for i in 0..5 {
        let tid = t.task(WORKER, "alpha", &format!("Merge task {i}")).await;
        let run_id = format!("run-merge-storm-{i}");
        t.exec(&format!(
            "INSERT INTO runs ( \
                 id, task_id, board, kind, origin, device, runner, state, cost_units, \
                 policy_version, created_at, started_at, ended_at, updated_at \
             ) VALUES ( \
                 '{run_id}', '{tid}', 'alpha', 'merge', 'managed', 'mac-pro', 'deterministic', \
                 'succeeded', 1, 'v1-default', {base_ms}, {base_ms}, {}, {} \
             );",
            base_ms + 30_000,
            base_ms + 30_000
        ));
    }

    let cmp = replay_schedule(
        &db_path,
        ReplayOptions {
            since: None,
            until: t.state.now() + TimeDelta::minutes(10),
            days: 1,
            candidate: None,
        },
    )
    .unwrap();
    assert_eq!(cmp.baseline.tasks_scheduled, 5);
    assert_eq!(
        cmp.baseline.conflict_blocks, 0,
        "deterministic merge contention must not inflate LLM conflict_blocks: {:?}",
        cmp.baseline
    );

    // Adding simultaneous LLM `worker` runs exceeding `parallel_tasks` / `repo:<REPO>:write`
    // (on a board with parallel_tasks=1 and 2 tasks sharing an explicit conflict key) STILL counts.
    for i in 0..2 {
        let tid = t
            .task_with(
                WORKER,
                json!({
                    "board": "alpha",
                    "title": format!("Shared lock worker {i}"),
                    "conflict_keys": [{ "key": "db:migrate", "max": 1 }]
                }),
            )
            .await;
        let run_id = format!("run-worker-lock-{i}");
        t.exec(&format!(
            "INSERT INTO runs ( \
                 id, task_id, board, kind, origin, device, runner, state, cost_units, \
                 policy_version, created_at, started_at, ended_at, updated_at \
             ) VALUES ( \
                 '{run_id}', '{tid}', 'alpha', 'worker', 'managed', 'mac-pro', 'acp', \
                 'succeeded', 2, 'v1-default', {base_ms}, {base_ms}, {}, {} \
             );",
            base_ms + 60_000,
            base_ms + 60_000
        ));
    }
    let cmp2 = replay_schedule(
        &db_path,
        ReplayOptions {
            since: None,
            until: t.state.now() + TimeDelta::minutes(10),
            days: 1,
            candidate: None,
        },
    )
    .unwrap();
    assert!(
        cmp2.baseline.conflict_blocks > 0,
        "LLM conflict_key blocks must still be counted: {:?}",
        cmp2.baseline
    );
}

#[tokio::test]
async fn starvation_respects_quota_holds_and_ignores_deterministic_merge_housekeeping() {
    let t = T::with(|cfg| {
        cfg.defaults.starvation_after_secs = 3600;
    });
    let dev_tok = create_device(&t, "mac-starv").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "quiet", &[REPO], 2).await;
    t.ok(
        "PATCH",
        "/v1/boards/quiet",
        None,
        Some(json!({ "usage_stop_at": 90 })),
    )
    .await;
    autopilot_board(&t, "busy", &[REPO], 2).await;
    heartbeat_device(&t, &dev_tok, "mac-starv", &["git:cloneable"], &[REPO], 4).await;

    let _q_task = t.task(WORKER, "quiet", "Waiting task").await;
    let b_task = t.task(WORKER, "busy", "Busy task").await;
    t.advance(TimeDelta::hours(2));
    heartbeat_device(&t, &dev_tok, "mac-starv", &["git:cloneable"], &[REPO], 4).await;
    let now_ms = t.state.now().timestamp_millis();

    // 1. Only deterministic `merge` and `housekeeping` runs on `busy` -> must NOT trigger
    //    starvation on `quiet`!
    t.exec(&format!(
        "INSERT INTO runs (id, task_id, board, kind, origin, device, runner, state, cost_units, \
         created_at, updated_at) VALUES \
         ('run-m1', '{b_task}', 'busy', 'merge', 'managed', 'mac-starv', 'deterministic', 'succeeded', 1, {now_ms}, {now_ms}), \
         ('run-h1', '{b_task}', 'busy', 'housekeeping', 'managed', 'mac-starv', 'deterministic', 'succeeded', 1, {now_ms}, {now_ms});"
    ));
    let s1 = t.sweep_pathologies();
    assert!(
        s1.filed.is_empty(),
        "merge/housekeeping runs must not trigger starvation: {s1:?}"
    );

    // 2. Add a real LLM worker run on `busy`, BUT report fresh usage over `usage_stop_at` (95% >= 90%) ->
    //    quota holds `quiet`, so starvation MUST NOT fire!
    t.exec(&format!(
        "INSERT INTO runs (id, task_id, board, kind, origin, device, runner, state, cost_units, \
         created_at, updated_at) VALUES \
         ('run-w1', '{b_task}', 'busy', 'worker', 'managed', 'mac-starv', 'acp', 'succeeded', 2, {now_ms}, {now_ms});"
    ));
    t.ok(
        "PUT",
        "/v1/usage/anthropic/default",
        None,
        Some(json!({
            "five_hour": { "percent": 95.0, "resets_at": super::iso(t.state.now() + TimeDelta::hours(2)) },
            "read_at": super::iso(t.state.now()),
        })),
    )
    .await;
    let s2 = t.sweep_pathologies();
    assert!(
        s2.filed.is_empty(),
        "quota-held board must not trigger starvation: {s2:?}"
    );

    // 3. Lower usage below `usage_stop_at` (20%) -> starvation DOES fire now!
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "PUT",
        "/v1/usage/anthropic/default",
        None,
        Some(json!({
            "five_hour": { "percent": 20.0, "resets_at": super::iso(t.state.now() + TimeDelta::hours(2)) },
            "read_at": super::iso(t.state.now()),
        })),
    )
    .await;
    let s3 = t.sweep_pathologies();
    assert_eq!(
        s3.filed.len(),
        1,
        "unheld starved board should fire once: {s3:?}"
    );
}

#[tokio::test]
async fn replay_excludes_deterministic_polls_and_pre_start_cancelled_runs() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("replay-filter.db");
    let db = Db::open(&db_path).unwrap();
    let t = T::over(db, |_| {});
    let dev_tok = create_device(&t, "mac-rf").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "rf", &[REPO], 2).await;
    heartbeat_device(&t, &dev_tok, "mac-rf", &["git:cloneable"], &[REPO], 4).await;

    let base_ms = t.state.now().timestamp_millis();
    // Seed 1 real worker run, 1 merge poll, 1 housekeeping poll, and 1 pre-start cancelled review
    // (task_id = NULL so unrun-task fallback doesn't synthesize extra items).
    t.exec(&format!(
        "INSERT INTO runs (id, task_id, board, kind, origin, device, runner, state, cost_units, \
         created_at, started_at, ended_at, updated_at) VALUES \
         ('run-real', NULL, 'rf', 'worker', 'managed', 'mac-rf', 'acp', 'succeeded', 2, {base_ms}, {base_ms}, {}, {}), \
         ('run-merge', NULL, 'rf', 'merge', 'managed', 'mac-rf', 'deterministic', 'succeeded', 1, {base_ms}, {base_ms}, {}, {}), \
         ('run-hk', NULL, 'rf', 'housekeeping', 'managed', 'mac-rf', 'deterministic', 'succeeded', 1, {base_ms}, {base_ms}, {}, {}), \
         ('run-cancel', NULL, 'rf', 'review', 'managed', 'mac-rf', 'acp', 'cancelled', 2, {base_ms}, NULL, {}, {});",
        base_ms + 60_000,
        base_ms + 60_000,
        base_ms + 1_000,
        base_ms + 1_000,
        base_ms + 1_000,
        base_ms + 1_000,
        base_ms + 500,
        base_ms + 500,
    ));

    let cmp = replay_schedule(
        &db_path,
        ReplayOptions {
            since: None,
            until: t.state.now() + TimeDelta::minutes(10),
            days: 1,
            candidate: None,
        },
    )
    .unwrap();
    assert_eq!(
        cmp.historical_runs, 1,
        "merge, housekeeping, and pre-start cancelled runs must be excluded: {cmp:?}"
    );
    assert_eq!(cmp.baseline.tasks_scheduled, 1);
}

#[tokio::test]
async fn conflict_hot_does_not_fire_due_to_waiting_external_runs() {
    let t = T::new();
    let runner_tok = create_device(&t, "runner-a").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "dotfiles", &[REPO], 2).await;
    heartbeat_device(&t, &runner_tok, "runner-a", &["git:cloneable"], &[REPO], 12).await;

    let t1 = t.task(WORKER, "dotfiles", "Blocked on user ask").await;
    let t2 = t.task(WORKER, "dotfiles", "Long running peer").await;
    let _t3 = t.task(WORKER, "dotfiles", "Ready waiter 1").await;
    let _t4 = t.task(WORKER, "dotfiles", "Ready waiter 2").await;

    // Claim t1 and t2 via pull dispatch (acquiring 2/2 `repo:<REPO>:write` locks).
    let (s, c1) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "runner-a",
            "free_units": 12,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [REPO],
            "supported_kinds": ["worker"],
            "max_claims": 2
        })),
    )
    .await;
    assert_eq!(s, 200, "{c1}");
    let run1_id = c1["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["task_id"] == t1)
        .unwrap()["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let run2_id = c1["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["task_id"] == t2)
        .unwrap()["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Worker 1 blocks t1 on an ask and enters `waiting_external`; Worker 2 stays `running`.
    assert_eq!(
        send_as(
            &t,
            &runner_tok,
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "running", "agent_id": WORKER, "lease_ttl_secs": 18000 })),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &runner_tok,
            "PATCH",
            &format!("/v1/runs/{run2_id}"),
            None,
            Some(json!({ "state": "running", "lease_ttl_secs": 18000 })),
        )
        .await
        .0,
        200
    );
    assert_eq!(t.claim(WORKER, &t1).await.0, 200);
    assert_eq!(
        t.patch(
            WORKER,
            &t1,
            json!({ "status": "blocked", "blocked_reason": "waiting on user ask" })
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send_as(
            &t,
            &runner_tok,
            "PATCH",
            &format!("/v1/runs/{run1_id}"),
            None,
            Some(json!({ "state": "waiting_external", "lease_ttl_secs": 18000 })),
        )
        .await
        .0,
        200
    );

    // Poll dispatch across 4 distinct hours while run1 remains in `waiting_external`.
    // Without the fix, `_t3` and `_t4` pass `parallel_tasks` (1/2) and hit `conflict_key`
    // (2/2) every hour, firing `signal:scheduler:conflict_hot:repo:<REPO>:write`.
    for _ in 0..4 {
        t.advance(TimeDelta::minutes(65));
        heartbeat_device(&t, &runner_tok, "runner-a", &["git:cloneable"], &[REPO], 12).await;
        let (s, resp) = send_as(
            &t,
            &runner_tok,
            "POST",
            "/v1/dispatch/claim",
            None,
            Some(json!({
                "device": "runner-a",
                "free_units": 12,
                "runners": ["acp"],
                "capabilities": ["git:cloneable"],
                "repos": [REPO],
                "supported_kinds": ["worker"],
                "max_claims": 1
            })),
        )
        .await;
        assert_eq!(s, 200, "{resp}");
        // Keep any newly claimed worker alive across the 4-hour test window.
        for item in resp["claimed"].as_array().unwrap() {
            let rid = item["run"]["id"].as_str().unwrap();
            let _ = send_as(
                &t,
                &runner_tok,
                "PATCH",
                &format!("/v1/runs/{rid}"),
                None,
                Some(json!({ "state": "running", "lease_ttl_secs": 18000 })),
            )
            .await;
        }
    }

    t.sweep_pathologies();
    let write_key = format!("repo:{REPO}:write");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM scheduler_holds WHERE reason = 'conflict_key' AND conflict_key = '{write_key}'"
        )),
        0,
        "waiting_external runs must not cause conflict_key holds"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:conflict_hot:{write_key}'"
        )),
        0,
        "conflict_hot must not fire due to waiting_external runs"
    );
}

#[tokio::test]
async fn starvation_skips_boards_with_recent_quota_hold_and_ignores_non_worker_curate_runs() {
    let t = T::new();
    let runner_tok = create_device(&t, "runner-a").await;
    let repo_a = "github.com/acme/alpha";
    let repo_b = "github.com/acme/beta";
    t.register(WORKER, Some(repo_a), None).await;
    autopilot_board(&t, "alpha", &[repo_a], 2).await;
    autopilot_board(&t, "beta", &[repo_b], 2).await;

    let _alpha_task = t.task(WORKER, "alpha", "Ready alpha task").await;
    let beta_task = t.task(WORKER, "beta", "Ready beta task").await;
    t.advance(TimeDelta::hours(7));
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-a",
        &["os:linux", "git:cloneable"],
        &[repo_a, repo_b],
        8,
    )
    .await;

    // 1. A non-worker `curate` run on `beta` must NOT trigger worker starvation on `alpha`.
    let (s, _) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "beta",
            "kind": "curate",
            "device": "runner-a",
            "runner": "acp"
        })),
    )
    .await;
    assert_eq!(s, 200);
    let s1 = t.sweep_pathologies();
    assert!(
        s1.filed.is_empty(),
        "non-worker curate run must not trigger starvation: {s1:?}"
    );

    // 2. Even when `beta` runs a `worker`, a recent `quota` hold on `alpha` inside the
    //    starvation window suppresses wake-up starvation false alarms.
    let now_ms = t.state.now().timestamp_millis();
    t.exec(&format!(
        "INSERT INTO scheduler_holds (at, board, reason, detail) \
         VALUES ({now_ms}, 'alpha', 'quota', 'held by weekly pace limit')"
    ));
    let (s, _) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": beta_task,
            "kind": "worker",
            "device": "runner-a",
            "runner": "acp"
        })),
    )
    .await;
    assert_eq!(s, 200);
    let s2 = t.sweep_pathologies();
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:starvation:alpha'"
        ),
        0,
        "board with recent quota hold inside window must not fire wake-up starvation: {s2:?}"
    );
}

#[tokio::test]
async fn starvation_fires_for_reserve_exempt_board_under_pace_hold_but_skips_usage_stop_at() {
    let t = T::with(|cfg| {
        cfg.defaults.starvation_after_secs = 3600;
    });
    let dev_tok = create_device(&t, "mac-starv-ex").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "exempt-q", &[REPO], 2).await;
    autopilot_board(&t, "busy-q", &[REPO], 2).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/exempt-q",
            Some(json!({ "reserve_exempt": true, "usage_stop_at": 90 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    heartbeat_device(&t, &dev_tok, "mac-starv-ex", &["git:cloneable"], &[REPO], 4).await;

    let _q_task = t.task(WORKER, "exempt-q", "Waiting exempt task").await;
    let b_task = t.task(WORKER, "busy-q", "Busy task").await;
    t.advance(TimeDelta::hours(2));
    heartbeat_device(&t, &dev_tok, "mac-starv-ex", &["git:cloneable"], &[REPO], 4).await;
    let now_ms = t.state.now().timestamp_millis();

    t.exec(&format!(
        "INSERT INTO runs (id, task_id, board, kind, origin, device, runner, state, cost_units, \
         created_at, updated_at) VALUES \
         ('run-w-ex', '{b_task}', 'busy-q', 'worker', 'managed', 'mac-starv-ex', 'acp', 'succeeded', 2, {now_ms}, {now_ms});"
    ));

    // Breach weekly pace (25% >= 15.83%) while below usage_stop_at (90%).
    let (s, _) = t
        .as_user(
            "PUT",
            "/v1/usage/anthropic/default/reserve",
            Some(json!({ "reserve": 5.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let reset = t.state.now() + TimeDelta::days(6);
    t.ok(
        "PUT",
        "/v1/usage/anthropic/default",
        None,
        Some(json!({
            "seven_day": { "percent": 0.0, "resets_at": super::iso(reset) },
            "read_at": super::iso(t.state.now()),
        })),
    )
    .await;
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "PUT",
        "/v1/usage/anthropic/default",
        None,
        Some(json!({
            "seven_day": { "percent": 25.0, "resets_at": super::iso(reset) },
            "read_at": super::iso(t.state.now()),
        })),
    )
    .await;

    // 1. Over usage_stop_at (95% >= 90%) suppresses starvation even for exempt-q.
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "PUT",
        "/v1/usage/anthropic/default",
        None,
        Some(json!({
            "five_hour": { "percent": 95.0, "resets_at": super::iso(t.state.now() + TimeDelta::hours(2)) },
            "seven_day": { "percent": 25.0, "resets_at": super::iso(reset) },
            "read_at": super::iso(t.state.now()),
        })),
    )
    .await;
    let s1 = t.sweep_pathologies();
    assert!(
        s1.filed.is_empty(),
        "usage_stop_at must still suppress starvation on exempt-q: {s1:?}"
    );

    // 2. Back below usage_stop_at (10% 5h), still over weekly pace (25% >= 15.83%):
    //    exempt-q is NOT pace-held, so starvation DOES fire!
    t.advance(TimeDelta::minutes(1));
    heartbeat_device(&t, &dev_tok, "mac-starv-ex", &["git:cloneable"], &[REPO], 4).await;
    t.ok(
        "PUT",
        "/v1/usage/anthropic/default",
        None,
        Some(json!({
            "five_hour": { "percent": 10.0, "resets_at": super::iso(t.state.now() + TimeDelta::hours(2)) },
            "seven_day": { "percent": 25.0, "resets_at": super::iso(reset) },
            "read_at": super::iso(t.state.now()),
        })),
    )
    .await;
    let s2 = t.sweep_pathologies();
    assert_eq!(
        s2.filed.len(),
        1,
        "reserve_exempt board under pace hold must not be skipped by starvation: {s2:?}"
    );
}

#[tokio::test]
async fn unschedulable_checks_on_demand_clone_feature_and_spawn_fail_ignores_cancelled_runs() {
    let t = T::new();
    let tok = create_device(&t, "mac-pro").await;
    t.register(WORKER, Some(REPO), None).await;

    let warm_repo = "github.com/example/warm";
    let cold_repo = "github.com/example/cold-missing";
    autopilot_board(&t, "cold", &[cold_repo], 1).await;
    let cold_task = t.task(WORKER, "cold", "Task on cold repo").await;

    // Online device advertises `git:cloneable` WITHOUT `git-clone-on-demand-v1` and lacks
    // `cold_repo` in `repos` -> `detect_unschedulable` must see zero matching devices!
    heartbeat_device(&t, &tok, "mac-pro", &["git:cloneable"], &[warm_repo], 8).await;
    let s0 = t.sweep_pathologies();
    assert!(
        s0.filed.is_empty(),
        "should only record first_seen_at on initial sweep: {s0:?}"
    );
    t.advance(TimeDelta::minutes(65));
    heartbeat_device(&t, &tok, "mac-pro", &["git:cloneable"], &[warm_repo], 8).await;
    let s1 = t.sweep_pathologies();
    assert_eq!(s1.filed.len(), 1, "expected unschedulable signal: {s1:?}");
    let unsched_sig = format!("signal:scheduler:unschedulable:{cold_task}");
    let fb_items = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await;
    assert!(
        fb_items
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["feedback"]["signature"] == unsched_sig),
        "expected {unsched_sig} for cold repo without git-clone-on-demand-v1: {fb_items}"
    );

    // 4 fast `Cancelled` runs (such as daemon missing-local-project cancellations) must NEVER
    // trip `signal:runner:spawn_fail` for `acp`.
    for i in 0..4 {
        let (s, created) = send_as(
            &t,
            &tok,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "device": "mac-pro",
                "board": "cold",
                "task_id": cold_task,
                "kind": "verdict",
                "origin": "managed",
                "runner": "acp",
                "cost_units": 1,
                "title": format!("cold verdict {i}"),
            })),
        )
        .await;
        assert_eq!(s, 200, "{created}");
        let rid = created["id"].as_str().unwrap();
        let (s, patched) = send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{rid}"),
            None,
            Some(json!({
                "state": "cancelled",
                "reason": "no T3 project for github.com/example/cold-missing on this device",
            })),
        )
        .await;
        assert_eq!(s, 200, "{patched}");
        t.advance(TimeDelta::seconds(5));
    }

    let s2 = t.sweep_pathologies();
    assert!(
        s2.filed.is_empty(),
        "cancelled missing-project runs must never trip signal:runner:spawn_fail: {s2:?}"
    );
    let fb_after = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await;
    assert!(
        !fb_after.as_array().unwrap().iter().any(|item| {
            item["feedback"]["signature"]
                .as_str()
                .unwrap_or("")
                .contains("spawn_fail")
        }),
        "cancelled missing-project runs must never file signal:runner:spawn_fail: {fb_after}"
    );
}

#[tokio::test]
async fn replay_spreads_work_across_heterogeneous_runners_and_reports_fleet_balance() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("fleet-balance-replay.db");
    let db = Db::open(&db_path).unwrap();
    let t = T::over(db, |_| {});
    let tok_a = create_device(&t, "runner-a").await;
    let tok_b = create_device(&t, "runner-b").await;
    t.register(WORKER, Some(REPO), None).await;
    let repo_a = "github.com/example/alpha";
    let repo_b = "github.com/example/beta";
    let repo_c = "github.com/example/gamma";
    autopilot_board(&t, "alpha", &[repo_a], 4).await;
    autopilot_board(&t, "beta", &[repo_b], 4).await;
    autopilot_board(&t, "gamma", &[repo_c], 4).await;

    // Same-tier heterogeneous runners (24u vs 8u, both pref=20) share work proportionally via
    // LeastAllocated spreading within the primary tier.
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
    let all_repos = [repo_a, repo_b, repo_c];
    heartbeat_device(&t, &tok_a, "runner-a", &[], &all_repos, 24).await;
    heartbeat_device(&t, &tok_b, "runner-b", &[], &all_repos, 8).await;

    // Seed 12 staggered 2u worker runs arriving 10s apart (each 5 minutes long) across 3 boards.
    // Previously sorting by absolute free units sent all 12 to runner-a (24 > 8) and 0 to runner-b;
    // ratio-based spreading allocates proportionally to 24:8 (9 on runner-a, 3 on runner-b).
    let base_ms = t.state.now().timestamp_millis();
    let boards = ["alpha", "beta", "gamma"];
    for i in 0..12_i64 {
        let board = boards[(i % 3) as usize];
        let tid = t.task(WORKER, board, &format!("Staggered task {i}")).await;
        let run_id = format!("run-spread-{i}");
        let start = base_ms + i * 10_000;
        let end = start + 300_000;
        t.exec(&format!(
            "INSERT INTO runs ( \
                 id, task_id, board, kind, origin, device, runner, state, cost_units, \
                 policy_version, created_at, started_at, ended_at, updated_at \
             ) VALUES ( \
                 '{run_id}', '{tid}', '{board}', 'worker', 'managed', 'runner-a', 'acp', \
                 'succeeded', 2, 'v1-default', {start}, {start}, {end}, {end} \
             );"
        ));
    }

    let cmp = replay_schedule(
        &db_path,
        ReplayOptions {
            since: None,
            until: t.state.now() + TimeDelta::minutes(30),
            days: 1,
            candidate: None,
        },
    )
    .unwrap();
    assert_eq!(cmp.baseline.tasks_scheduled, 12);
    assert_eq!(cmp.baseline.p50_wait_secs, Some(0.0));
    let dev_a: board_proto::DeviceName = "runner-a".parse().unwrap();
    let dev_b: board_proto::DeviceName = "runner-b".parse().unwrap();
    let runs_a = cmp.baseline.device_runs.get(&dev_a).copied().unwrap_or(0);
    let runs_b = cmp.baseline.device_runs.get(&dev_b).copied().unwrap_or(0);
    assert_eq!(runs_a + runs_b, 12, "{:?}", cmp.baseline.device_runs);
    assert!(
        runs_b >= 2 && runs_a >= 6,
        "expected proportional fleet spreading (24u vs 8u), got {:?}",
        cmp.baseline.device_runs
    );
    assert!(
        cmp.baseline.device_utilization_gini < 0.15,
        "expected balanced device_utilization_gini < 0.15, got {:.4} ({:?})",
        cmp.baseline.device_utilization_gini,
        cmp.baseline.device_runs
    );
    assert!(
        cmp.baseline.primary_tier_utilization_gini < 0.15,
        "expected balanced primary_tier_utilization_gini < 0.15, got {:.4}",
        cmp.baseline.primary_tier_utilization_gini
    );
    assert!((cmp.baseline.primary_tier_share - 1.0).abs() < 1e-9);
    assert_eq!(cmp.baseline.spillover_runs, 0);
}

#[tokio::test]
async fn replay_evaluates_tiered_spillover_primary_share_and_zero_wait_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("tiered-spillover-replay.db");
    let db = Db::open(&db_path).unwrap();
    let t = T::over(db, |_| {});
    let air_tok = create_device(&t, "laptop-air").await;
    let mbp_tok = create_device(&t, "laptop-mbp").await;
    let pro_tok = create_device(&t, "laptop-pro").await;
    t.register(WORKER, Some(REPO), None).await;
    let repo_a = "github.com/example/tier-alpha";
    let repo_b = "github.com/example/tier-beta";
    let repo_c = "github.com/example/tier-gamma";
    autopilot_board(&t, "alpha", &[repo_a], 4).await;
    autopilot_board(&t, "beta", &[repo_b], 4).await;
    autopilot_board(&t, "gamma", &[repo_c], 4).await;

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
    let all_repos = [repo_a, repo_b, repo_c];
    // Primary tier capacity = 8u (Air) + 4u (laptop-mbp) = 12u (6 x 2u tasks).
    // Spillover tier capacity = 8u (Pro, 4 x 2u tasks).
    heartbeat_device(&t, &air_tok, "laptop-air", &[], &all_repos, 8).await;
    heartbeat_device(&t, &mbp_tok, "laptop-mbp", &[], &all_repos, 4).await;
    heartbeat_device(&t, &pro_tok, "laptop-pro", &[], &all_repos, 8).await;

    let base_ms = t.state.now().timestamp_millis();
    let boards = ["alpha", "beta", "gamma"];
    // Seed 9 simultaneous-ish 2u runs (18u total > 12u primary cap): 6 primary + 3 immediate spillover.
    for i in 0..9_i64 {
        let board = boards[(i % 3) as usize];
        let tid = t.task(WORKER, board, &format!("Tiered task {i}")).await;
        let run_id = format!("run-tier-{i}");
        let start = base_ms + i * 5_000;
        let end = start + 300_000;
        t.exec(&format!(
            "INSERT INTO runs ( \
                 id, task_id, board, kind, origin, device, runner, state, cost_units, \
                 policy_version, created_at, started_at, ended_at, updated_at \
             ) VALUES ( \
                 '{run_id}', '{tid}', '{board}', 'worker', 'managed', 'laptop-air', 'acp', \
                 'succeeded', 2, 'v1-default', {start}, {start}, {end}, {end} \
             );"
        ));
    }

    let cmp = replay_schedule(
        &db_path,
        ReplayOptions {
            since: None,
            until: t.state.now() + TimeDelta::minutes(30),
            days: 1,
            candidate: None,
        },
    )
    .unwrap();
    let b = &cmp.baseline;
    assert_eq!(b.tasks_scheduled, 9);
    assert_eq!(b.primary_tier_runs, 6, "{b:?}");
    assert_eq!(b.spillover_runs, 3, "{b:?}");
    assert!((b.primary_tier_share - (6.0 / 9.0)).abs() < 1e-6, "{b:?}");
    assert_eq!(b.spillover_p50_wait_secs, Some(0.0), "{b:?}");
    assert_eq!(b.spillover_p90_wait_secs, Some(0.0), "{b:?}");
    assert!(
        b.primary_tier_utilization_gini < 0.10,
        "primary tier (Air 8u + laptop-mbp 4u) should spread evenly: {b:?}"
    );
    let air: board_proto::DeviceName = "laptop-air".parse().unwrap();
    let mbp: board_proto::DeviceName = "laptop-mbp".parse().unwrap();
    let pro: board_proto::DeviceName = "laptop-pro".parse().unwrap();
    assert_eq!(b.device_runs.get(&air), Some(&4), "{b:?}");
    assert_eq!(b.device_runs.get(&mbp), Some(&2), "{b:?}");
    assert_eq!(b.device_runs.get(&pro), Some(&3), "{b:?}");
}

#[tokio::test]
async fn sleepable_offline_and_wait_for_device_suppress_unschedulable_false_positives() {
    let t = T::new();
    let vps_tok = create_device(&t, "vps-runner").await;
    let sleep_tok = create_device(&t, "sleep-laptop").await;
    let _always_on_tok = create_device(&t, "always-on-box").await;
    t.register(WORKER, Some(REPO), None).await;
    autopilot_board(&t, "sleep-board", &[REPO], 4).await;

    // Mark `sleep-laptop` as `sleepable = true` (leaving `always-on-box` non-sleepable).
    let (s, upd) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/sleep-laptop",
            Some(json!({ "sleepable": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{upd}");

    // Only `vps-runner` is online (Linux). `sleep-laptop` has never heartbeated yet (`offline`).
    heartbeat_device(&t, &vps_tok, "vps-runner", &["os:linux"], &[REPO], 8).await;

    // 1. Task parked via `wait_for_device` (open and blocked): excluded from `ready`, never
    //    triggers `unschedulable`.
    let t_wait_open = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "sleep-board",
                "agent": WORKER,
                "title": "Waiting on sleep-laptop (open)",
                "wait_for_device": "sleep-laptop"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(t.get_task(&t_wait_open).await["ready"], false);

    // 2. Ready task pinned via `requires: ["device:sleep-laptop"]` while sleepable host is offline.
    let t_pin_sleep = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "sleep-board",
                "agent": WORKER,
                "title": "Pinned to offline sleep-laptop",
                "requires": ["device:sleep-laptop"]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 3. Negative control A: ready task pinned to offline NON-sleepable `always-on-box`.
    let t_pin_nonsleep = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "sleep-board",
                "agent": WORKER,
                "title": "Pinned to offline always-on-box",
                "requires": ["device:always-on-box"]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 4. Negative control B: ready task requiring a capability no device has (`tool:gpu`).
    let t_gpu = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "sleep-board",
                "agent": WORKER,
                "title": "Needs missing GPU",
                "requires": ["tool:gpu"]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Initial sweep starts timers; advance past `unschedulable_after_secs` (1h) keeping only
    // `vps-runner` online.
    let s0 = t.sweep_pathologies();
    assert!(s0.filed.is_empty(), "{s0:?}");
    t.advance(TimeDelta::minutes(65));
    heartbeat_device(&t, &vps_tok, "vps-runner", &["os:linux"], &[REPO], 8).await;
    let s1 = t.sweep_pathologies();
    assert_eq!(
        s1.filed.len(),
        2,
        "only non-sleepable offline + missing-cap tasks should fire unschedulable: {s1:?}"
    );
    let fb_sigs: Vec<String> = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["feedback"]["signature"].as_str().map(str::to_owned))
        .collect();
    assert!(
        fb_sigs.contains(&format!("signal:scheduler:unschedulable:{t_pin_nonsleep}")),
        "expected unschedulable for non-sleepable offline device: {fb_sigs:?}"
    );
    assert!(
        fb_sigs.contains(&format!("signal:scheduler:unschedulable:{t_gpu}")),
        "expected unschedulable for missing tool:gpu: {fb_sigs:?}"
    );
    assert!(
        !fb_sigs.contains(&format!("signal:scheduler:unschedulable:{t_wait_open}")),
        "wait_for_device task must not fire unschedulable: {fb_sigs:?}"
    );
    assert!(
        !fb_sigs.contains(&format!("signal:scheduler:unschedulable:{t_pin_sleep}")),
        "offline sleepable device must suppress false unschedulable: {fb_sigs:?}"
    );

    // Now heartbeat `sleep-laptop` once with `os:macos`, let it go stale (>90s), and add a
    // ready task requiring `os:macos`: must ALSO stay suppressed while `sleep-laptop` is stale.
    heartbeat_device(
        &t,
        &sleep_tok,
        "sleep-laptop",
        &["os:macos", "device:sleep-laptop"],
        &[REPO],
        8,
    )
    .await;
    // Notice `t_wait_open` was automatically unparked when `sleep-laptop` heartbeated online!
    assert_eq!(t.get_task(&t_wait_open).await["ready"], true);

    t.advance(TimeDelta::seconds(120));
    heartbeat_device(&t, &vps_tok, "vps-runner", &["os:linux"], &[REPO], 8).await;
    let t_macos = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "sleep-board",
                "agent": WORKER,
                "title": "Needs macOS on sleeping laptop",
                "requires": ["os:macos"]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let _ = t.sweep_pathologies();
    t.advance(TimeDelta::minutes(65));
    heartbeat_device(&t, &vps_tok, "vps-runner", &["os:linux"], &[REPO], 8).await;
    let s2 = t.sweep_pathologies();
    assert!(
        s2.filed.is_empty(),
        "stale sleepable macOS device must suppress false unschedulable for os:macos task: {s2:?}"
    );
    let fb_sigs_after: Vec<String> = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["feedback"]["signature"].as_str().map(str::to_owned))
        .collect();
    assert!(
        !fb_sigs_after.contains(&format!("signal:scheduler:unschedulable:{t_macos}")),
        "os:macos task must stay suppressed while sleep-laptop is stale: {fb_sigs_after:?}"
    );
}

#[tokio::test]
async fn conflict_hot_hold_floor_filters_brief_merge_serialization() {
    let t = T::new();
    let _runner_tok = create_device(&t, "runner-a").await;
    autopilot_board(&t, "vps", &[REPO], 2).await;

    // Align to the current UTC hour boundary so `at / 3_600_000` buckets are exact.
    let now_ms = t.state.now().timestamp_millis();
    let base_hour_ms = (now_ms / 3_600_000) * 3_600_000;
    let advance_to = |t: &T, target_ms: i64| {
        let delta = target_ms - t.state.now().timestamp_millis();
        if delta > 0 {
            t.advance(TimeDelta::milliseconds(delta));
        }
    };
    let seed_run_hour = |t: &T, hr: i64| {
        let at = base_hour_ms + hr * 3_600_000 + 1_000;
        t.exec(&format!(
            "INSERT INTO runs ( \
                 id, board, kind, origin, device, runner, state, cost_units, \
                 policy_version, created_at, updated_at \
             ) VALUES ( \
                 'run-active-hr-{hr}', 'vps', 'merge', 'managed', 'runner-a', 'deterministic', \
                 'succeeded', 1, 'v1-default', {at}, {at} \
             );"
        ));
    };
    let seed_hold = |t: &T, hr: i64, idx: usize, key: &str| {
        let at = base_hour_ms + hr * 3_600_000 + 2_000 + (idx as i64) * 1_000;
        t.exec(&format!(
            "INSERT INTO scheduler_holds (at, board, reason, detail, conflict_key) \
             VALUES ({at}, 'vps', 'conflict_key', 'at capacity (1/1)', '{key}');"
        ));
    };

    // 1. 6 active hours (hours 0..6): 35 holds concentrated in only 2/6 hours (33.3% >= 30%)
    //    must NOT fire because fewer than 3 distinct UTC hours were held.
    for hr in 0..6 {
        seed_run_hour(&t, hr);
    }
    let two_hour_key = "repo:github.com/acme/burst:merge";
    for idx in 0..35 {
        seed_hold(&t, (idx % 2) as i64, idx, two_hour_key);
    }
    advance_to(&t, base_hour_ms + 5 * 3_600_000 + 60_000);
    t.sweep_pathologies();
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:conflict_hot:{two_hour_key}'"
        )),
        0,
        "holds in only 2 distinct UTC hours must not trigger conflict_hot even above the hold floor"
    );

    // 2. 8 active hours (hours 0..8): 6 brief `:merge` holds across 3/8 active hours (37.5%)
    //    must NOT fire `signal:scheduler:conflict_hot`.
    for hr in 6..8 {
        seed_run_hour(&t, hr);
    }
    let vps_merge_key = "repo:github.com/acme/infra:merge";
    for idx in 0..6 {
        seed_hold(&t, (idx % 3) as i64, idx, vps_merge_key);
    }
    advance_to(&t, base_hour_ms + 7 * 3_600_000 + 60_000);
    t.sweep_pathologies();
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:conflict_hot:{vps_merge_key}'"
        )),
        0,
        "6 brief :merge holds across 3/8 active hours must not trigger conflict_hot"
    );

    // 3. 20 active hours (hours 0..20): 17 brief `:merge` holds across 6/20 active hours (30.0%)
    //    and 29 holds across 6/20 active hours (just below the 30-hold floor) must NOT fire.
    for hr in 8..20 {
        seed_run_hour(&t, hr);
    }
    let ab_merge_key = "repo:github.com/syz51/agent-board:merge";
    for idx in 0..17 {
        seed_hold(&t, (idx % 6) as i64, idx, ab_merge_key);
    }
    advance_to(&t, base_hour_ms + 19 * 3_600_000 + 60_000);
    t.sweep_pathologies();
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:conflict_hot:{ab_merge_key}'"
        )),
        0,
        "17 brief :merge holds across 6/20 active hours must not trigger conflict_hot"
    );
    for idx in 17..29 {
        seed_hold(&t, (idx % 6) as i64, idx, ab_merge_key);
    }
    t.sweep_pathologies();
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:conflict_hot:{ab_merge_key}'"
        )),
        0,
        "29 holds across 6/20 active hours (below floor 30) must not trigger conflict_hot"
    );

    // 4. Adding the 30th hold crosses the floor (30 holds across 6/20 active hours = 30.0%)
    //    and fires `signal:scheduler:conflict_hot`, as does sustained `:write` contention.
    seed_hold(&t, 5, 29, ab_merge_key);
    let write_key = "repo:github.com/acme/repo:write";
    for idx in 0..60 {
        seed_hold(&t, (idx % 10) as i64, idx, write_key);
    }
    let sweep = t.sweep_pathologies();
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:conflict_hot:{ab_merge_key}'"
        )),
        1,
        "30 holds across 6/20 active hours (exact 30.0%) must trigger conflict_hot ({sweep:?})"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:conflict_hot:{write_key}'"
        )),
        1,
        "sustained :write contention (60 holds across 10/20 active hours) must trigger conflict_hot"
    );
}

#[tokio::test]
async fn starvation_ignores_recent_autopilot_or_resume_activation_and_measures_wait_from_wake() {
    let t = T::with(|cfg| {
        cfg.defaults.starvation_after_secs = 3600;
    });
    let runner_tok = create_device(&t, "runner-wake").await;
    let repo_a = "github.com/acme/alpha";
    let repo_b = "github.com/acme/beta";
    let repo_c = "github.com/acme/gamma";
    t.register(WORKER, Some(repo_a), None).await;

    // `alpha` starts with autopilot OFF; `beta` starts active + autopilot ON; `gamma` starts
    // active + autopilot ON then gets paused.
    t.ok(
        "POST",
        "/v1/boards",
        Some(WORKER),
        Some(json!({
            "slug": "alpha",
            "title": "alpha",
            "goal": "goal",
            "repos": [repo_a],
            "autopilot": false,
        })),
    )
    .await;
    autopilot_board(&t, "beta", &[repo_b], 2).await;
    autopilot_board(&t, "gamma", &[repo_c], 2).await;

    let alpha_task = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Old ready auto task while autopilot off",
                "auto": true,
            }),
        )
        .await;
    let beta_task = t.task(WORKER, "beta", "Busy worker task").await;
    let _gamma_task = t.task(WORKER, "gamma", "Old task on paused board").await;

    // Pause `gamma` right away.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/gamma",
            Some(json!({ "status": "paused" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // Advance 24h so both `alpha` and `gamma` tasks look 24h old before wake-up.
    t.advance(TimeDelta::hours(24));
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-wake",
        &["os:linux", "git:cloneable"],
        &[repo_a, repo_b, repo_c],
        8,
    )
    .await;

    // `beta` claims a managed worker run, then `alpha` turns autopilot ON and `gamma` resumes.
    let (s, _) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": beta_task,
            "kind": "worker",
            "device": "runner-wake",
            "runner": "acp"
        })),
    )
    .await;
    assert_eq!(s, 200);

    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/alpha",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/gamma",
            Some(json!({ "status": "active" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // 1. 10 seconds after activation/resume: neither `alpha` nor `gamma` may trigger a false
    //    wake-up starvation signal (regression for board-feedback-1758 / 1759).
    t.advance(TimeDelta::seconds(10));
    let s1 = t.sweep_pathologies();
    assert!(
        s1.filed.is_empty(),
        "recently activated/resumed boards must not fire wake-up starvation: {s1:?}"
    );

    // 2. Also verify legacy `board_updated` events without explicit `$.autopilot` key suppress
    //    wake-up starvation (as emitted by pre-upgrade servers).
    t.exec(
        "UPDATE events SET payload = '{\"fields\":[\"autopilot\"]}' \
         WHERE board = 'alpha' AND type = 'board_updated'",
    );
    let s1_legacy = t.sweep_pathologies();
    assert!(
        s1_legacy.filed.is_empty(),
        "legacy autopilot board_updated without boolean value must still suppress wake-up starvation: {s1_legacy:?}"
    );

    // 3. Also verify `ready_to_leased_secs` on `alpha_task` measures wait from autopilot wake
    //    (15s), not from original 24h creation time.
    t.advance(TimeDelta::seconds(5));
    let (s, alpha_run) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": alpha_task,
            "kind": "worker",
            "device": "runner-wake",
            "runner": "acp"
        })),
    )
    .await;
    assert_eq!(s, 200);
    let alpha_run_id = alpha_run["id"].as_str().unwrap();
    let (s, v) = send_as(
        &t,
        &runner_tok,
        "PATCH",
        &format!("/v1/runs/{alpha_run_id}"),
        None,
        Some(json!({ "state": "running" })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let (s, v) = send_as(
        &t,
        &runner_tok,
        "PATCH",
        &format!("/v1/runs/{alpha_run_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let alpha_r2l: i64 = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            Ok(cx.db.query_row(
                "SELECT ready_to_leased_secs FROM run_outcomes WHERE run_id = ?1",
                [alpha_run_id],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(
        alpha_r2l, 15,
        "ready_to_leased_secs must start at autopilot wake, not 24h off-autopilot creation"
    );

    // 4. Advance past a full starvation window (1h + 5m) with `gamma` still receiving 0 worker
    //    runs while `beta` runs again -> `gamma` DOES fire starvation, reporting ~1.1h wait
    //    (since resume) instead of 25h.
    t.advance(TimeDelta::hours(1) + TimeDelta::minutes(5));
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-wake",
        &["os:linux", "git:cloneable"],
        &[repo_a, repo_b, repo_c],
        8,
    )
    .await;
    let (s, _) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": beta_task,
            "kind": "worker",
            "device": "runner-wake",
            "runner": "acp"
        })),
    )
    .await;
    assert_eq!(s, 200);
    let s2 = t.sweep_pathologies();
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM feedback WHERE signature = 'signal:scheduler:starvation:gamma'"
        ),
        1,
        "resumed board that stays starved for a full window must fire starvation: {s2:?}"
    );
    let gamma_title: String = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            Ok(cx.db.query_row(
                "SELECT t.title FROM feedback f JOIN tasks t ON t.id = f.task \
             WHERE f.signature = 'signal:scheduler:starvation:gamma'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert!(
        gamma_title.contains("starved for 1.1h"),
        "expected wait measured from board resume (~1.1h), got: {gamma_title}"
    );
}

#[tokio::test]
async fn starvation_ignores_recent_auto_flip_backpressure_hold_and_long_worker_completion() {
    let t = T::with(|cfg| {
        cfg.defaults.starvation_after_secs = 3600;
    });
    let runner_tok = create_device(&t, "runner-edge").await;
    let repo_auto = "github.com/acme/auto-flip";
    let repo_bp = "github.com/acme/backpressure";
    let repo_long = "github.com/acme/long-run";
    let repo_busy = "github.com/acme/busy-edge";
    t.register(WORKER, Some(repo_auto), None).await;

    autopilot_board(&t, "auto-flip", &[repo_auto], 2).await;
    autopilot_board(&t, "backpressure", &[repo_bp], 2).await;
    autopilot_board(&t, "long-run", &[repo_long], 2).await;
    autopilot_board(&t, "busy-edge", &[repo_busy], 2).await;

    let manual_task = t
        .task_with(
            WORKER,
            json!({
                "board": "auto-flip",
                "title": "Manual task flipped to auto later",
                "auto": false,
            }),
        )
        .await;
    let _bp_task = t
        .task(WORKER, "backpressure", "Waiting behind review backlog")
        .await;
    let long_task = t.task(WORKER, "long-run", "Long running worker task").await;
    let _long_waiting = t.task(WORKER, "long-run", "Second waiting task").await;
    let busy_task = t.task(WORKER, "busy-edge", "Busy task").await;

    // Seed a long-running managed worker on `long-run` started at t=0.
    let start_ms = t.state.now().timestamp_millis();
    t.exec(&format!(
        "INSERT INTO runs (id, task_id, board, kind, origin, device, runner, state, cost_units, \
         created_at, updated_at) VALUES \
         ('run-long-1', '{long_task}', 'long-run', 'worker', 'managed', 'runner-edge', 'acp', 'running', 2, {start_ms}, {start_ms});"
    ));

    // Advance 3 hours (past 1h starvation window).
    t.advance(TimeDelta::hours(3));
    heartbeat_device(
        &t,
        &runner_tok,
        "runner-edge",
        &["os:linux", "git:cloneable"],
        &[repo_auto, repo_bp, repo_long, repo_busy],
        8,
    )
    .await;
    let now_ms = t.state.now().timestamp_millis();

    // 1. Flip the 3h-old manual task to `auto: true` just now.
    let ver = t.get_task(&manual_task).await["version"].clone();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{manual_task}"),
        Some(WORKER),
        Some(json!({ "agent": WORKER, "version": ver, "auto": true })),
    )
    .await;

    // 2. Record a recent review-backlog backpressure hold on `backpressure` inside the window.
    t.exec(&format!(
        "INSERT INTO scheduler_holds (at, board, reason, detail) \
         VALUES ({now_ms}, 'backpressure', 'capacity', \
                 'board backpressure paused new workers while 4 tasks wait in review (limit 4)')"
    ));

    // 3. Complete the 3h-long worker run on `long-run` inside the window.
    t.exec(&format!(
        "UPDATE runs SET state = 'succeeded', ended_at = {now_ms}, updated_at = {now_ms} \
         WHERE id = 'run-long-1'"
    ));

    // 4. `busy-edge` claims a new worker run.
    let (s, _) = send_as(
        &t,
        &runner_tok,
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": busy_task,
            "kind": "worker",
            "device": "runner-edge",
            "runner": "acp"
        })),
    )
    .await;
    assert_eq!(s, 200);

    // None of `auto-flip`, `backpressure`, or `long-run` should fire false starvation.
    t.advance(TimeDelta::seconds(10));
    let sweep = t.sweep_pathologies();
    assert!(
        sweep.filed.is_empty(),
        "recent auto flip, backpressure hold, and long worker completion must suppress starvation: {sweep:?}"
    );
}

#[tokio::test]
async fn scheduler_holds_endpoint_lists_filters_and_validates() {
    let t = T::new();
    let repo_vps = "github.com/acme/vps";
    let repo_alpha = "github.com/acme/alpha";
    t.register(WORKER, Some(repo_vps), None).await;
    autopilot_board(&t, "vps", &[repo_vps], 2).await;
    autopilot_board(&t, "alpha", &[repo_alpha], 2).await;

    let tok_a = create_device(&t, "mac-a").await;
    let tok_b = create_device(&t, "mac-b").await;
    heartbeat_device(&t, &tok_a, "mac-a", &[], &[repo_vps], 4).await;
    heartbeat_device(&t, &tok_b, "mac-b", &[], &[repo_alpha], 4).await;

    // 1. Trigger a real `requires` hold via `POST /v1/dispatch/claim`.
    let vps_task: String = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(WORKER),
            Some(json!({
                "board": "vps",
                "title": "Needs docker runner",
                "body": "requires docker",
                "acceptance": "ok",
                "agent": WORKER,
                "auto": true,
                "requires": ["docker"]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let (status, body) = send_as(
        &t,
        &tok_a,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "mac-a",
            "free_units": 4,
            "runners": ["acp"],
            "capabilities": [],
            "repos": [repo_vps],
            "max_claims": 1
        })),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    // 2. Seed additional holds across boards, devices, reasons, policy versions, and ages:
    //    - one 10 minutes newer on `alpha` with `conflict_key` under `v2-tuned`
    //    - one 30 hours older (outside default 24h window, inside 35d retention)
    //    - one 40 days older (outside 35d retention window)
    let t0 = t.state.now().timestamp_millis();
    let t_newer = t0 + TimeDelta::minutes(10).num_milliseconds();
    let t_30h_ago = t0 - TimeDelta::hours(30).num_milliseconds();
    let t_40d_ago = t0 - TimeDelta::days(40).num_milliseconds();

    t.exec(&format!(
        "INSERT INTO scheduler_holds (at, board, task_id, device, reason, detail, conflict_key, policy_version) \
         VALUES \
         ({t_newer}, 'alpha', 'alpha-1', 'mac-b', 'conflict_key', 'held by active run', 'repo:alpha', 'v2-tuned'), \
         ({t_30h_ago}, 'vps', '{vps_task}', 'mac-a', 'quota', 'weekly pace limit reached', NULL, 'v1-default'), \
         ({t_40d_ago}, 'vps', '{vps_task}', 'mac-a', 'capacity', 'old hold past retention', NULL, 'v1-default')"
    ));
    t.advance(TimeDelta::minutes(15));

    // 3. Default query (24h window): returns the 2 recent holds, newest first; excludes 30h-ago & 40d-ago.
    let resp: board_proto::SchedulerHoldsResponse =
        serde_json::from_value(t.ok("GET", "/v1/scheduler/holds", None, None).await).unwrap();
    assert_eq!(resp.total, 2);
    assert_eq!(resp.holds.len(), 2);
    assert_eq!(resp.retention_days, 35);
    assert_eq!(
        resp.holds[0]
            .board
            .as_ref()
            .map(board_proto::BoardSlug::as_str),
        Some("alpha")
    );
    assert_eq!(
        resp.holds[0].reason,
        board_proto::DispatchHoldReason::ConflictKey
    );
    assert_eq!(resp.holds[0].conflict_key.as_deref(), Some("repo:alpha"));
    assert_eq!(resp.holds[0].policy_version.as_deref(), Some("v2-tuned"));
    assert_eq!(
        resp.holds[1]
            .board
            .as_ref()
            .map(board_proto::BoardSlug::as_str),
        Some("vps")
    );
    assert_eq!(
        resp.holds[1].task_id.as_ref().map(|id| id.as_str()),
        Some(vps_task.as_str())
    );
    assert_eq!(
        resp.holds[1].device.as_ref().map(|d| d.as_str()),
        Some("mac-a")
    );
    assert_eq!(
        resp.holds[1].reason,
        board_proto::DispatchHoldReason::Requires
    );
    assert!(
        resp.holds[1]
            .detail
            .as_deref()
            .unwrap_or("")
            .contains("docker")
    );

    // 4. Filter by board, task, device, reason, and policy_version.
    let by_board: board_proto::SchedulerHoldsResponse = serde_json::from_value(
        t.ok("GET", "/v1/scheduler/holds?board=vps", None, None)
            .await,
    )
    .unwrap();
    assert_eq!(by_board.total, 1);
    assert_eq!(
        by_board.holds[0].reason,
        board_proto::DispatchHoldReason::Requires
    );

    let by_combo: board_proto::SchedulerHoldsResponse = serde_json::from_value(
        t.ok(
            "GET",
            "/v1/scheduler/holds?board=alpha&task=alpha-1&device=mac-b&reason=conflict_key&policy_version=v2-tuned",
            None,
            None,
        )
        .await,
    )
    .unwrap();
    assert_eq!(by_combo.total, 1);
    assert_eq!(
        by_combo.holds[0].conflict_key.as_deref(),
        Some("repo:alpha")
    );

    // 5. Explicit `since` reaches back to the 30h-ago row, and clamps at 35d retention so 40d-ago stays excluded.
    let since_45d =
        (t.state.now() - TimeDelta::days(45)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let wide: board_proto::SchedulerHoldsResponse = serde_json::from_value(
        t.ok(
            "GET",
            &format!("/v1/scheduler/holds?since={since_45d}&limit=2"),
            None,
            None,
        )
        .await,
    )
    .unwrap();
    assert_eq!(
        wide.total, 3,
        "should include 2 recent + 30h-ago, excluding 40d-ago"
    );
    assert_eq!(
        wide.holds.len(),
        2,
        "limit=2 caps returned rows while total reports 3"
    );
    assert_eq!(wide.since, t.state.now() - TimeDelta::days(35));

    // 6. Boundary validation rejects out-of-range limit, unknown/bogus reason, and invalid policy_version.
    for (query, needle) in [
        ("limit=0", "limit=0"),
        ("limit=501", "limit=501"),
        ("reason=unknown", "unknown scheduler hold reason"),
        ("reason=not_a_real_reason", "unknown scheduler hold reason"),
        ("policy_version=bad%20ver", "policy_version"),
    ] {
        let (code, err_code, v) = t
            .fail("GET", &format!("/v1/scheduler/holds?{query}"), None, None)
            .await;
        assert_eq!(code, 400, "{query}: {v}");
        assert_eq!(err_code, "invalid", "{query}: {v}");
        assert!(
            v["message"].as_str().unwrap_or("").contains(needle),
            "{query}: {v}"
        );
        assert!(
            !v["next"].as_str().unwrap_or("").is_empty(),
            "{query}: missing next hint: {v}"
        );
    }

    // 7. Unauthenticated request is rejected with 401.
    let (status, _) = t.send("GET", "/v1/scheduler/holds", &[], None).await;
    assert_eq!(status, 401);
}

#[tokio::test]
async fn interactive_runs_excluded_from_scheduler_latency_and_wum_metrics() {
    let t = T::new();
    let pro_tok = create_device(&t, "mac-pro").await;
    let air_tok = create_device(&t, "mac-air").await;
    t.register(WORKER, Some(REPO), None).await;

    let repo_a = "github.com/example/a";
    let repo_b = "github.com/example/b";
    autopilot_board(&t, "alpha", &[repo_a], 4).await;
    autopilot_board(&t, "beta", &[repo_b], 4).await;

    heartbeat_device(&t, &pro_tok, "mac-pro", &["git:cloneable"], &[repo_a], 12).await;
    heartbeat_device(&t, &air_tok, "mac-air", &["git:cloneable"], &[repo_b], 8).await;

    // 1. Managed worker run on `alpha` via `mac-pro` (2u, 60s -> 2.0 wum; wait 10s; start 5s; conflict 15s).
    let _t1 = t.task(WORKER, "alpha", "Alpha managed task").await;
    t.advance(TimeDelta::seconds(10));
    let (status, claimed) = send_as(
        &t,
        &pro_tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "mac-pro",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [repo_a]
        })),
    )
    .await;
    assert_eq!(status, 200, "{claimed}");
    let r1 = claimed["claimed"][0]["run"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.advance(TimeDelta::seconds(5));
    let (status, v) = send_as(
        &t,
        &pro_tok,
        "PATCH",
        &format!("/v1/runs/{r1}"),
        None,
        Some(json!({ "state": "running" })),
    )
    .await;
    assert_eq!(status, 200, "{v}");
    t.advance(TimeDelta::seconds(60));
    let (status, v) = send_as(
        &t,
        &pro_tok,
        "PATCH",
        &format!("/v1/runs/{r1}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "conflict_wait_secs": 15,
                "tokens_in": 10_000,
                "cached_tokens": 6_000,
                "tokens_out": 400,
                "reasoning_tokens": 50
            }
        })),
    )
    .await;
    assert_eq!(status, 200, "{v}");

    // 2. Newly closed multi-day interactive run on `beta` / `mac-air`, even with a claimed
    //    task and a prior `conflict_key` scheduler hold on that task.
    let beta_task = t.task(WORKER, "beta", "Beta interactive task").await;
    let hold_at = t.state.now().timestamp_millis();
    t.exec(&format!(
        "INSERT INTO scheduler_holds (at, board, task_id, device, reason, detail, conflict_key, policy_version) \
         VALUES ({hold_at}, 'beta', '{beta_task}', 'mac-air', 'conflict_key', 'held', 'repo:beta', 'v1-default')"
    ));
    t.advance(TimeDelta::minutes(5));

    const INTERACTIVE_AGENT: &str = "claude:interactive-multiday";
    let (status, v) = send_as(
        &t,
        &air_tok,
        "POST",
        "/v1/agents",
        Some(INTERACTIVE_AGENT),
        Some(json!({
            "id": INTERACTIVE_AGENT,
            "runtime": "claude",
            "device": "mac-air",
            "repo": repo_b,
            "cwd": "/tmp/beta"
        })),
    )
    .await;
    assert_eq!(status, 200, "{v}");
    let (status, v) = send_as(
        &t,
        &air_tok,
        "POST",
        &format!("/v1/tasks/{beta_task}/claim"),
        Some(INTERACTIVE_AGENT),
        Some(json!({ "agent": INTERACTIVE_AGENT })),
    )
    .await;
    assert_eq!(status, 200, "{v}");
    // Stay idle in waiting_external for 9 days, then end with token usage.
    let (status, v) = send_as(
        &t,
        &air_tok,
        "POST",
        &format!("/v1/agents/{INTERACTIVE_AGENT}/state"),
        Some(INTERACTIVE_AGENT),
        Some(json!({ "state": "idle", "paused_until": null })),
    )
    .await;
    assert_eq!(status, 200, "{v}");
    t.advance(TimeDelta::days(9));
    let (status, v) = send_as(
        &t,
        &air_tok,
        "POST",
        &format!("/v1/agents/{INTERACTIVE_AGENT}/state"),
        Some(INTERACTIVE_AGENT),
        Some(json!({
            "state": "ended",
            "paused_until": null,
            "token_usage": {
                "tokens_in": 50_000,
                "cached_tokens": 35_000,
                "tokens_out": 1_500,
                "reasoning_tokens": 250
            }
        })),
    )
    .await;
    assert_eq!(status, 200, "{v}");

    // Verify `record_run_outcome` stored NULL for all 5 latency/wum columns while keeping
    // board/device/kind/terminal_state and token telemetry intact.
    struct InteractiveOutcomeRow {
        board: Option<String>,
        device: Option<String>,
        kind: String,
        terminal_state: String,
        r2l: Option<i64>,
        l2r: Option<i64>,
        rsecs: Option<i64>,
        cwait: Option<i64>,
        wum: Option<f64>,
        ti: Option<i64>,
        ct: Option<i64>,
        to: Option<i64>,
        rt: Option<i64>,
        wch: Option<i64>,
    }
    let row = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            Ok(cx.db.query_row(
                "SELECT board, device, kind, terminal_state, \
                        ready_to_leased_secs, leased_to_running_secs, running_secs, \
                        conflict_wait_secs, weight_unit_minutes, \
                        tokens_in, cached_tokens, tokens_out, reasoning_tokens, warm_cache_hit \
                 FROM run_outcomes WHERE kind = 'interactive'",
                [],
                |r| {
                    Ok(InteractiveOutcomeRow {
                        board: r.get(0)?,
                        device: r.get(1)?,
                        kind: r.get(2)?,
                        terminal_state: r.get(3)?,
                        r2l: r.get(4)?,
                        l2r: r.get(5)?,
                        rsecs: r.get(6)?,
                        cwait: r.get(7)?,
                        wum: r.get(8)?,
                        ti: r.get(9)?,
                        ct: r.get(10)?,
                        to: r.get(11)?,
                        rt: r.get(12)?,
                        wch: r.get(13)?,
                    })
                },
            )?)
        })
        .unwrap();
    assert_eq!(row.board.as_deref(), Some("beta"));
    assert_eq!(row.device.as_deref(), Some("mac-air"));
    assert_eq!(row.kind, "interactive");
    assert_eq!(row.terminal_state, "succeeded");
    assert_eq!(
        row.r2l, None,
        "interactive ready_to_leased_secs must be NULL"
    );
    assert_eq!(
        row.l2r, None,
        "interactive leased_to_running_secs must be NULL"
    );
    assert_eq!(row.rsecs, None, "interactive running_secs must be NULL");
    assert_eq!(
        row.cwait, None,
        "interactive conflict_wait_secs must be NULL"
    );
    assert_eq!(
        row.wum, None,
        "interactive weight_unit_minutes must be NULL"
    );
    assert_eq!(row.ti, Some(50_000));
    assert_eq!(row.ct, Some(35_000));
    assert_eq!(row.to, Some(1_500));
    assert_eq!(row.rt, Some(250));
    assert_eq!(row.wch, Some(1));

    // 3. Seed a legacy historical interactive `run_outcomes` row with huge multi-day timing/wum
    //    values to verify `scheduler_stats` ignores them without needing a manual DB backfill.
    let now_ms = t.state.now().timestamp_millis();
    let legacy_start = now_ms - TimeDelta::days(9).num_milliseconds();
    t.exec(&format!(
        "INSERT INTO runs ( \
             id, origin, kind, runner, state, device, board, cost_units, \
             created_at, started_at, ended_at, updated_at \
         ) VALUES ( \
             'run-interactive-legacy-9d', 'interactive', 'interactive', 'claude', 'succeeded', \
             'mac-air', 'beta', 1, {legacy_start}, {legacy_start}, {now_ms}, {now_ms} \
         ); \
         INSERT INTO run_outcomes ( \
             run_id, board, device, kind, terminal_state, \
             ready_to_leased_secs, leased_to_running_secs, running_secs, conflict_wait_secs, \
             weight_unit_minutes, tokens_in, cached_tokens, tokens_out, reasoning_tokens, \
             warm_cache_hit, recorded_at \
         ) VALUES ( \
             'run-interactive-legacy-9d', 'beta', 'mac-air', 'interactive', 'succeeded', \
             86400, 3600, 1906136, 2440243, \
             56263003.7, 30000, 20000, 900, 180, \
             1, {now_ms} \
         )"
    ));

    // 4. Verify `/v1/stats/scheduler` excludes both new and legacy interactive rows from all
    //    latency and weight-unit-minute metrics while preserving runs_by_kind and tokens_by_kind.
    let stats = t.ok("GET", "/v1/stats/scheduler?days=30", None, None).await;
    assert_eq!(stats["runs_total"], 3, "{stats}");
    assert_eq!(stats["runs_by_kind"]["worker"], 1, "{stats}");
    assert_eq!(stats["runs_by_kind"]["interactive"], 2, "{stats}");
    assert!(
        (stats["total_weight_unit_minutes"].as_f64().unwrap() - 2.0).abs() < 1e-6,
        "expected 2.0 wum from managed worker only: {stats}"
    );

    assert_eq!(stats["ready_to_leased_secs"]["count"], 1, "{stats}");
    assert_eq!(stats["ready_to_leased_secs"]["p50"], 10.0, "{stats}");
    assert_eq!(stats["ready_to_leased_secs"]["p90"], 10.0, "{stats}");
    assert_eq!(stats["leased_to_running_secs"]["count"], 1, "{stats}");
    assert_eq!(stats["leased_to_running_secs"]["p50"], 5.0, "{stats}");
    assert_eq!(stats["running_secs"]["count"], 1, "{stats}");
    assert_eq!(stats["running_secs"]["p50"], 60.0, "{stats}");
    assert_eq!(stats["running_secs"]["p90"], 60.0, "{stats}");
    assert_eq!(stats["conflict_wait_secs"]["count"], 1, "{stats}");
    assert_eq!(stats["conflict_wait_secs"]["p50"], 15.0, "{stats}");
    assert_eq!(stats["conflict_wait_secs"]["p90"], 15.0, "{stats}");

    let per_board = stats["per_board"].as_array().unwrap();
    let alpha = per_board.iter().find(|b| b["board"] == "alpha").unwrap();
    let beta = per_board.iter().find(|b| b["board"] == "beta").unwrap();
    assert_eq!(alpha["runs"], 1);
    assert!((alpha["weight_unit_minutes"].as_f64().unwrap() - 2.0).abs() < 1e-6);
    assert!((alpha["fair_share_percent"].as_f64().unwrap() - 100.0).abs() < 1e-6);
    assert_eq!(alpha["ready_to_leased_p50_secs"], 10.0);
    assert_eq!(beta["runs"], 2);
    assert!((beta["weight_unit_minutes"].as_f64().unwrap()).abs() < 1e-6);
    assert!((beta["fair_share_percent"].as_f64().unwrap()).abs() < 1e-6);
    assert!(beta["ready_to_leased_p50_secs"].is_null(), "{beta}");
    assert!(beta["ready_to_leased_p90_secs"].is_null(), "{beta}");

    let per_device = stats["per_device"].as_array().unwrap();
    let pro = per_device
        .iter()
        .find(|d| d["device"] == "mac-pro")
        .unwrap();
    let air = per_device
        .iter()
        .find(|d| d["device"] == "mac-air")
        .unwrap();
    assert_eq!(pro["runs"], 1);
    assert!((pro["weight_unit_minutes"].as_f64().unwrap() - 2.0).abs() < 1e-6);
    assert_eq!(air["runs"], 2);
    assert!((air["weight_unit_minutes"].as_f64().unwrap()).abs() < 1e-6);

    let per_policy = stats["per_policy_version"].as_array().unwrap();
    let v1 = per_policy
        .iter()
        .find(|p| p["policy_version"] == "v1-default")
        .unwrap();
    let unv = per_policy
        .iter()
        .find(|p| p["policy_version"] == "unversioned")
        .unwrap();
    assert_eq!(v1["runs"], 1);
    assert!((v1["total_weight_unit_minutes"].as_f64().unwrap() - 2.0).abs() < 1e-6);
    assert_eq!(v1["ready_to_leased_p50_secs"], 10.0);
    assert_eq!(v1["running_p50_secs"], 60.0);
    assert_eq!(unv["runs"], 2);
    assert!((unv["total_weight_unit_minutes"].as_f64().unwrap()).abs() < 1e-6);
    assert!(unv["ready_to_leased_p50_secs"].is_null(), "{unv}");
    assert!(unv["ready_to_leased_p90_secs"].is_null(), "{unv}");
    assert!(unv["running_p50_secs"].is_null(), "{unv}");

    // Token telemetry remains intact across all runs including interactive.
    assert_eq!(stats["runs_with_tokens"], 3, "{stats}");
    assert_eq!(stats["tokens_in_total"], 90_000, "{stats}");
    assert_eq!(stats["cached_tokens_total"], 61_000, "{stats}");
    assert_eq!(stats["tokens_out_total"], 2_800, "{stats}");
    assert_eq!(stats["reasoning_tokens_total"], 480, "{stats}");
    assert_eq!(stats["tokens_by_kind"]["interactive"]["runs"], 2, "{stats}");
    assert_eq!(
        stats["tokens_by_kind"]["interactive"]["tokens_in"], 80_000,
        "{stats}"
    );
    assert_eq!(
        stats["tokens_by_kind"]["interactive"]["cached_tokens"], 55_000,
        "{stats}"
    );
    assert_eq!(
        stats["tokens_by_kind"]["interactive"]["tokens_out"], 2_400,
        "{stats}"
    );
    assert_eq!(
        stats["tokens_by_kind"]["interactive"]["reasoning_tokens"], 430,
        "{stats}"
    );
    assert_eq!(stats["tokens_by_kind"]["worker"]["runs"], 1, "{stats}");
    assert_eq!(
        stats["tokens_by_kind"]["worker"]["tokens_in"], 10_000,
        "{stats}"
    );
}

#[tokio::test]
async fn cancelled_pre_review_deferrals_skip_run_outcomes_while_keeping_runs_cooldown_and_normal_cancellations()
 {
    let t = T::new();
    let repo = "github.com/example/pre-review-defer";
    t.register(WORKER, Some(repo), None).await;
    autopilot_board(&t, "prerev", &[repo], 4).await;

    let tok = create_device(&t, "mac-rev").await;
    heartbeat_device(&t, &tok, "mac-rev", &["os:macos"], &[repo], 8).await;

    let task_id = t
        .task(WORKER, "prerev", "Pre-review deferral telemetry")
        .await;
    assert_eq!(t.claim(WORKER, &task_id).await.0, 200);
    assert_eq!(
        t.patch(WORKER, &task_id, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{task_id}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "note",
            "text": "pr: https://github.com/example/pre-review-defer/pull/42"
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

    let claim_review = || {
        json!({
            "device": "mac-rev",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["os:macos"],
            "repos": [repo],
            "supported_kinds": ["review"],
            "max_claims": 1
        })
    };

    // 1. Each zero-LLM pre-review deferral status skips `run_outcomes` while preserving
    //    the `runs` audit row and server-side deferral cooldown (`is_review_in_deferral_cooldown`).
    for (status, has_cooldown) in [
        ("review_ci_pending", true),
        ("review_pr_wait", true),
        ("review_branch_updated", true),
        ("noop", false),
    ] {
        let (cs, claim_body) = send_as(
            &t,
            &tok,
            "POST",
            "/v1/dispatch/claim",
            None,
            Some(claim_review()),
        )
        .await;
        assert_eq!(cs, 200, "{status}: {claim_body}");
        assert_eq!(
            claim_body["claimed"][0]["task_id"], task_id,
            "{status}: expected task to be claimable: {claim_body}"
        );
        let run_id = claim_body["claimed"][0]["run"]["id"]
            .as_str()
            .unwrap()
            .to_owned();

        let wait_until = (t.state.now() + TimeDelta::minutes(15)).to_rfc3339();
        let outcome = if has_cooldown {
            json!({
                "status": status,
                "defer_secs": 60,
                "wait_until": wait_until,
                "skipped_llm": true
            })
        } else {
            json!({
                "status": status,
                "skipped_llm": true
            })
        };
        let (ps, patch_body) = send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({
                "state": "cancelled",
                "reason": format!("pre-review {status}"),
                "outcome": outcome
            })),
        )
        .await;
        assert_eq!(ps, 200, "{status}: {patch_body}");

        // `runs` audit row stays intact with cancelled state and outcome.
        assert_eq!(
            t.count(&format!(
                "SELECT COUNT(*) FROM runs WHERE id = '{run_id}' AND kind = 'review' AND state = 'cancelled'"
            )),
            1,
            "{status}: runs audit row must be preserved"
        );
        // Zero `run_outcomes` rows written for pre-review deferrals.
        assert_eq!(
            t.count(&format!(
                "SELECT COUNT(*) FROM run_outcomes WHERE run_id = '{run_id}'"
            )),
            0,
            "{status}: cancelled pre-review deferral must not write a run_outcomes row"
        );

        if has_cooldown {
            // Deferral cooldown still holds at +0s and +59s, and clears at +60s.
            let (s_now, r_now) = send_as(
                &t,
                &tok,
                "POST",
                "/v1/dispatch/claim",
                None,
                Some(claim_review()),
            )
            .await;
            assert_eq!(s_now, 200, "{status}: {r_now}");
            assert!(
                r_now["claimed"].as_array().unwrap().is_empty(),
                "{status}: deferral cooldown must hold immediately: {r_now}"
            );

            t.advance(TimeDelta::seconds(59));
            let (s_59, r_59) = send_as(
                &t,
                &tok,
                "POST",
                "/v1/dispatch/claim",
                None,
                Some(claim_review()),
            )
            .await;
            assert_eq!(s_59, 200, "{status}: {r_59}");
            assert!(
                r_59["claimed"].as_array().unwrap().is_empty(),
                "{status}: deferral cooldown must still hold at +59s: {r_59}"
            );

            t.advance(TimeDelta::seconds(1));
        }
    }

    // 2. Genuine cancelled review runs (without deferral status) and deterministic bounce
    //    outcomes (`conflict_rework_bounced`, `failed_checks_bounced`) still record
    //    `run_outcomes` rows normally.
    for (label, outcome) in [
        ("genuine_cancel", None),
        (
            "conflict_rework_bounced",
            Some(json!({ "status": "conflict_rework_bounced", "skipped_llm": true })),
        ),
        (
            "failed_checks_bounced",
            Some(json!({ "status": "failed_checks_bounced", "skipped_llm": true })),
        ),
    ] {
        let (cs, claim_body) = send_as(
            &t,
            &tok,
            "POST",
            "/v1/dispatch/claim",
            None,
            Some(claim_review()),
        )
        .await;
        assert_eq!(cs, 200, "{label}: {claim_body}");
        assert_eq!(claim_body["claimed"][0]["task_id"], task_id);
        let run_id = claim_body["claimed"][0]["run"]["id"]
            .as_str()
            .unwrap()
            .to_owned();

        let mut body = json!({
            "state": "cancelled",
            "reason": format!("cancelled ({label})")
        });
        if let Some(o) = outcome {
            body["outcome"] = o;
        }
        let (ps, patch_body) = send_as(
            &t,
            &tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(body),
        )
        .await;
        assert_eq!(ps, 200, "{label}: {patch_body}");

        assert_eq!(
            t.count(&format!(
                "SELECT COUNT(*) FROM run_outcomes WHERE run_id = '{run_id}' AND kind = 'review' AND terminal_state = 'cancelled'"
            )),
            1,
            "{label}: non-deferral cancelled review run must still record run_outcomes"
        );
    }

    // 3. Scheduler stats only count the 3 non-deferral review runs, not the 4 skipped deferrals.
    assert_eq!(
        t.count("SELECT COUNT(*) FROM runs WHERE kind = 'review' AND state = 'cancelled'"),
        7
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM run_outcomes WHERE kind = 'review'"),
        3
    );
    let stats: board_proto::SchedulerStats = serde_json::from_value(
        t.ok("GET", "/v1/stats/scheduler?board=prerev", None, None)
            .await,
    )
    .unwrap();
    assert_eq!(
        stats.runs_total, 3,
        "scheduler stats must exclude deferred review runs: {stats:?}"
    );
    assert_eq!(stats.runs_by_kind.get("review").copied(), Some(3));
    assert_eq!(
        stats.runs_by_terminal_state.get("cancelled").copied(),
        Some(3)
    );
}

#[tokio::test]
async fn scheduler_stats_omits_zero_run_control_and_service_host_devices() {
    let t = T::new();
    t.board("ops-board", &[REPO]).await;

    let runner_idle_tok = create_device(&t, "runner-idle").await;
    let runner_active_tok = create_device(&t, "runner-active").await;
    let ctrl_idle_tok = create_device(&t, "ctrl-idle").await;
    let ctrl_active_tok = create_device(&t, "ctrl-active").await;
    let svc_idle_tok = create_device(&t, "svc-idle").await;
    let svc_active_tok = create_device(&t, "svc-active").await;
    let _ = (&runner_idle_tok, &ctrl_idle_tok, &svc_idle_tok);

    for (name, role) in [
        ("ctrl-idle", "control"),
        ("ctrl-active", "control"),
        ("svc-idle", "service_host"),
        ("svc-active", "service_host"),
    ] {
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/admin/devices/{name}"),
                Some(json!({ "role": role })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{name}: {v}");
    }

    // Record one completed run in the window for each of the three active devices
    // (`runner-active`, `ctrl-active`, `svc-active`).
    for (device, tok) in [
        ("runner-active", &runner_active_tok),
        ("ctrl-active", &ctrl_active_tok),
        ("svc-active", &svc_active_tok),
    ] {
        let (s, run) = send_as(
            &t,
            tok,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "board": "ops-board",
                "kind": "command",
                "device": device,
                "runner": "deterministic"
            })),
        )
        .await;
        assert_eq!(s, 200, "{device}: {run}");
        let run_id = run["id"].as_str().unwrap();

        t.advance(TimeDelta::seconds(2));
        let (s, v) = send_as(
            &t,
            tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await;
        assert_eq!(s, 200, "{device}: {v}");

        t.advance(TimeDelta::seconds(30));
        let (s, v) = send_as(
            &t,
            tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await;
        assert_eq!(s, 200, "{device}: {v}");
    }

    // Mark active runner online via heartbeat (after the runs advance the clock); keep
    // `runner-idle` offline.
    heartbeat_device(&t, &runner_active_tok, "runner-active", &[], &[REPO], 8).await;

    // Push fresh host telemetry for `ctrl-idle`, `ctrl-active`, and `svc-active` so their live
    // status resolves to `online`; leave `svc-idle` token-only (`offline`).
    for host in ["ctrl-idle", "ctrl-active", "svc-active"] {
        let (s, v) = t
            .as_user(
                "POST",
                &format!("/v1/hosts/{host}/health"),
                Some(json!({ "collector": "host", "ttl_secs": 300 })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{host}: {v}");
    }

    // Unfiltered query: zero-run Control and ServiceHost devices are omitted, zero-run Runner
    // devices remain seeded, and any device with runs in the window is included with live status.
    let stats = t.ok("GET", "/v1/stats/scheduler?days=7", None, None).await;
    let devs = stats["per_device"].as_array().unwrap();
    let find = |name: &str| devs.iter().find(|d| d["device"] == name);

    assert!(
        find("ctrl-idle").is_none(),
        "zero-run control device must be omitted from per_device: {devs:?}"
    );
    assert!(
        find("svc-idle").is_none(),
        "zero-run service_host device must be omitted from per_device: {devs:?}"
    );

    let runner_idle = find("runner-idle").expect("zero-run runner must be included");
    assert_eq!(runner_idle["runs"], 0);
    assert_eq!(runner_idle["status"], "offline");

    for active in ["runner-active", "ctrl-active", "svc-active"] {
        let row = find(active).unwrap_or_else(|| panic!("active {active} missing: {devs:?}"));
        assert_eq!(row["runs"], 1, "{active}: {row}");
        assert_eq!(row["succeeded"], 1, "{active}: {row}");
        assert_eq!(row["status"], "online", "{active}: {row}");
    }

    // Board-filtered query: only devices with matching runs appear, still keeping live status.
    let filtered = t
        .ok(
            "GET",
            "/v1/stats/scheduler?days=7&board=ops-board",
            None,
            None,
        )
        .await;
    let fdevs = filtered["per_device"].as_array().unwrap();
    assert_eq!(fdevs.len(), 3, "{fdevs:?}");
    for active in ["runner-active", "ctrl-active", "svc-active"] {
        let row = fdevs
            .iter()
            .find(|d| d["device"] == active)
            .unwrap_or_else(|| panic!("filtered active {active} missing: {fdevs:?}"));
        assert_eq!(row["runs"], 1, "{active}: {row}");
        assert_eq!(row["status"], "online", "{active}: {row}");
    }
}

#[tokio::test]
async fn non_worker_managed_runs_on_old_tasks_record_sub_minute_ready_to_leased_secs_via_dispatch()
{
    let t = T::new();
    let repo = "github.com/example/non-worker-r2l";
    t.register(WORKER, Some(repo), None).await;
    let tok = create_device(&t, "mac-nonworker").await;
    heartbeat_device(&t, &tok, "mac-nonworker", &["git:cloneable"], &[repo], 16).await;

    // 1. Setup four boards / tasks at T0 (5 days before becoming eligible for their runs):
    //    (a) Verdict board: `verdict_judges = false`, `curate_every_secs = 0` initially.
    t.board("vboard", &[repo]).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/vboard",
            Some(json!({
                "autopilot": true,
                "verdict_judges": false,
                "curate_every_secs": 0
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let verdict_task = t
        .task_with(
            WORKER,
            json!({
                "board": "vboard",
                "title": "Proposal: 5-day-old proposal",
                "body": "Proposal: created while verdict_judges was off",
                "priority": "p1",
                "auto": false
            }),
        )
        .await;

    //    (b) Triage board (`board-feedback`): starts off-autopilot.
    let triage_task = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Old feedback\nreported 5d ago" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    //    (c) Goal board: autopilot on with non-empty goal and a task started at T0.
    t.board("gboard", &[repo]).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/gboard",
            Some(json!({
                "autopilot": true,
                "goal": "Ship accurate scheduler telemetry",
                "goal_review_every_secs": 60
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let goal_task = t.task(WORKER, "gboard", "5-day-old task to finish").await;
    assert_eq!(t.claim(WORKER, &goal_task).await.0, 200);

    //    (d) Housekeeping (AnswerGoneAsker) board: old task blocked on an ask from an ended agent.
    autopilot_board(&t, "hk-ask", &[repo], 2).await;
    let gone_asker = "t3:gone-asker";
    t.register(gone_asker, Some(repo), None).await;
    let hk_ask_task = t
        .task(gone_asker, "hk-ask", "5-day-old task with ask")
        .await;
    assert_eq!(t.claim(gone_asker, &hk_ask_task).await.0, 200);
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(gone_asker),
            Some(json!({
                "board": "hk-ask",
                "task": hk_ask_task,
                "agent": gone_asker,
                "kind": "decision",
                "question": "Proceed with Option A? Reason: design",
                "options": ["Option A", "Option B"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    assert_eq!(
        t.patch(
            gone_asker,
            &hk_ask_task,
            json!({ "status": "blocked", "blocked_reason": format!("waiting on ask #{ask_id}") })
        )
        .await
        .0,
        200
    );
    t.ok(
        "POST",
        &format!("/v1/agents/{gone_asker}/state"),
        Some(gone_asker),
        Some(json!({ "state": "ended", "paused_until": null })),
    )
    .await;

    //    (e) Housekeeping (ReleaseAwayOwner) board: old doing task whose owner goes idle later.
    autopilot_board(&t, "hk-away", &[repo], 2).await;
    let away_worker = "t3:away-worker";
    t.register(away_worker, Some(repo), None).await;
    let hk_away_task = t.task(away_worker, "hk-away", "5-day-old doing task").await;
    assert_eq!(t.claim(away_worker, &hk_away_task).await.0, 200);

    // 2. Advance 5 full days so every task's `created_at` is 432,000s in the past.
    t.advance(TimeDelta::days(5));
    t.register(WORKER, Some(repo), None).await;
    heartbeat_device(&t, &tok, "mac-nonworker", &["git:cloneable"], &[repo], 16).await;

    let run_r2l = |t: &T, run_id: &str| -> (Option<i64>, Option<i64>) {
        t.state
            .db()
            .read(t.state.now(), t.state.settings(), |cx| {
                let stored_ready: Option<i64> =
                    cx.db
                        .query_row("SELECT ready_at FROM runs WHERE id = ?1", [run_id], |r| {
                            r.get(0)
                        })?;
                let r2l: Option<i64> = cx.db.query_row(
                    "SELECT ready_to_leased_secs FROM run_outcomes WHERE run_id = ?1",
                    [run_id],
                    |r| r.get(0),
                )?;
                Ok((stored_ready, r2l))
            })
            .unwrap()
    };

    async fn finish_run(t: &T, tok: &str, run_id: &str) {
        let (s, v) = send_as(
            t,
            tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "running" })),
        )
        .await;
        assert_eq!(s, 200, "{v}");
        let (s, v) = send_as(
            t,
            tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await;
        assert_eq!(s, 200, "{v}");
    }

    // 3a. Verdict: enable `verdict_judges = true`, wait 15s, claim via pull-dispatch.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/vboard",
            Some(json!({ "verdict_judges": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.advance(TimeDelta::seconds(15));
    let (s, vc) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "mac-nonworker",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [repo],
            "supported_kinds": ["verdict"],
            "max_claims": 1
        })),
    )
    .await;
    assert_eq!(s, 200, "{vc}");
    assert_eq!(vc["claimed"][0]["task_id"], verdict_task, "{vc}");
    let verdict_run_id = vc["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    finish_run(&t, &tok, &verdict_run_id).await;
    let (v_stored, v_r2l) = run_r2l(&t, &verdict_run_id);
    assert!(v_stored.is_some(), "verdict run must persist runs.ready_at");
    assert_eq!(
        v_r2l,
        Some(15),
        "verdict ready_to_leased_secs must reflect eligibility (15s), not 5-day task age"
    );

    // 3b. Triage: enable `autopilot = true` on `board-feedback`, wait 20s, claim via pull-dispatch.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.advance(TimeDelta::seconds(20));
    let (s, tc) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "mac-nonworker",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [repo],
            "supported_kinds": ["triage"],
            "max_claims": 1
        })),
    )
    .await;
    assert_eq!(s, 200, "{tc}");
    assert_eq!(tc["claimed"][0]["task_id"], triage_task, "{tc}");
    let triage_run_id = tc["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    finish_run(&t, &tok, &triage_run_id).await;
    let (t_stored, t_r2l) = run_r2l(&t, &triage_run_id);
    assert!(t_stored.is_some(), "triage run must persist runs.ready_at");
    assert_eq!(
        t_r2l,
        Some(20),
        "triage ready_to_leased_secs must reflect board wake (20s), not 5-day task age"
    );

    // 3c. Goal: mark the 5-day-old task `done`, wait 25s, claim Goal run via pull-dispatch.
    let (s, v) = t
        .done(
            WORKER,
            &goal_task,
            json!([{ "kind": "artifact", "value": "shipped" }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.advance(TimeDelta::seconds(25));
    let (s, gc) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "mac-nonworker",
            "free_units": 8,
            "runners": ["acp"],
            "capabilities": ["git:cloneable"],
            "repos": [repo],
            "supported_kinds": ["goal"],
            "max_claims": 1
        })),
    )
    .await;
    assert_eq!(s, 200, "{gc}");
    assert_eq!(gc["claimed"][0]["task_id"], goal_task, "{gc}");
    let goal_run_id = gc["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    finish_run(&t, &tok, &goal_run_id).await;
    let (g_stored, g_r2l) = run_r2l(&t, &goal_run_id);
    assert!(g_stored.is_some(), "goal run must persist runs.ready_at");
    assert_eq!(
        g_r2l,
        Some(25),
        "goal ready_to_leased_secs must reflect task_done (25s), not 5-day task age"
    );

    // 3d. Housekeeping (AnswerGoneAsker): answer the ask, wait 10s, claim via pull-dispatch.
    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "Option A" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.advance(TimeDelta::seconds(10));
    let (s, hkc) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "mac-nonworker",
            "free_units": 8,
            "runners": ["deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [repo],
            "supported_kinds": ["housekeeping"],
            "max_claims": 1
        })),
    )
    .await;
    assert_eq!(s, 200, "{hkc}");
    assert_eq!(hkc["claimed"][0]["task_id"], hk_ask_task, "{hkc}");
    let hk_ask_run_id = hkc["claimed"][0]["run"]["id"].as_str().unwrap().to_owned();
    finish_run(&t, &tok, &hk_ask_run_id).await;
    let (hka_stored, hka_r2l) = run_r2l(&t, &hk_ask_run_id);
    assert!(
        hka_stored.is_some(),
        "housekeeping (ask) run must persist runs.ready_at"
    );
    assert_eq!(
        hka_r2l,
        Some(10),
        "housekeeping (ask) ready_to_leased_secs must reflect answered_at (10s), not 5-day task age"
    );
    // Mark ask #1 handled (as the deterministic housekeeping runner would) so step 3e claims
    // `hk_away_task` cleanly.
    t.ok(
        "POST",
        &format!("/v1/tasks/{hk_ask_task}/notes"),
        Some(WORKER),
        Some(json!({
            "agent": WORKER,
            "kind": "decision",
            "text": format!("ask #{ask_id} answered: Option A")
        })),
    )
    .await;

    // 3e. Housekeeping (ReleaseAwayOwner): owner goes idle, 2 idle notices + 5m grace + 12s.
    t.ok(
        "POST",
        &format!("/v1/agents/{away_worker}/state"),
        Some(away_worker),
        Some(json!({ "state": "idle", "paused_until": null })),
    )
    .await;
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
    // 5m grace + 12s after repeat notice.
    t.advance(TimeDelta::minutes(5) + TimeDelta::seconds(12));
    heartbeat_device(&t, &tok, "mac-nonworker", &["git:cloneable"], &[repo], 16).await;
    let (s, hkc2) = send_as(
        &t,
        &tok,
        "POST",
        "/v1/dispatch/claim",
        None,
        Some(json!({
            "device": "mac-nonworker",
            "free_units": 8,
            "runners": ["deterministic"],
            "capabilities": ["git:cloneable"],
            "repos": [repo],
            "supported_kinds": ["housekeeping"],
            "max_claims": 1
        })),
    )
    .await;
    assert_eq!(s, 200, "{hkc2}");
    // Complete ask #1's note or verify ReleaseAwayOwner was claimed (if hk_ask_task wasn't
    // transitioned by deterministic runner in this test, it might be claimed first; claim up to 2).
    let hk_away_run_id = if hkc2["claimed"][0]["task_id"] == hk_away_task {
        hkc2["claimed"][0]["run"]["id"].as_str().unwrap().to_owned()
    } else {
        let (s, hkc3) = send_as(
            &t,
            &tok,
            "POST",
            "/v1/dispatch/claim",
            None,
            Some(json!({
                "device": "mac-nonworker",
                "free_units": 8,
                "runners": ["deterministic"],
                "capabilities": ["git:cloneable"],
                "repos": [repo],
                "supported_kinds": ["housekeeping"],
                "max_claims": 1
            })),
        )
        .await;
        assert_eq!(s, 200, "{hkc3}");
        assert_eq!(hkc3["claimed"][0]["task_id"], hk_away_task, "{hkc3}");
        hkc3["claimed"][0]["run"]["id"].as_str().unwrap().to_owned()
    };
    finish_run(&t, &tok, &hk_away_run_id).await;
    let (hk2_stored, hk2_r2l) = run_r2l(&t, &hk_away_run_id);
    assert!(
        hk2_stored.is_some(),
        "housekeeping (away) run must persist runs.ready_at"
    );
    assert_eq!(
        hk2_r2l,
        Some(12),
        "housekeeping (away) ready_to_leased_secs must reflect repeat notice + 5m grace (12s)"
    );

    // 4. Overall scheduler stats must show sub-minute p90 across all recorded non-worker runs.
    let stats = t.ok("GET", "/v1/stats/scheduler?days=7", None, None).await;
    let p90 = stats["ready_to_leased_secs"]["p90"].as_f64().unwrap();
    assert!(
        p90 < 60.0,
        "scheduler ready_to_leased_secs p90 must stay sub-minute (<60s), got {p90}: {stats}"
    );
}

#[tokio::test]
async fn last_ready_ms_for_run_handles_verdict_triage_goal_and_housekeeping_without_stored_ready_at()
 {
    let t = T::new();
    let repo = "github.com/example/fallback-r2l";
    t.register(WORKER, Some(repo), None).await;
    let tok = create_device(&t, "mac-fallback").await;
    heartbeat_device(&t, &tok, "mac-fallback", &["git:cloneable"], &[repo], 16).await;

    autopilot_board(&t, "alpha", &[repo], 4).await;

    // Seed multi-day-old tasks at T0.
    let v_task = t
        .task_with(
            WORKER,
            json!({
                "board": "alpha",
                "title": "Old task turned into proposal",
                "auto": false
            }),
        )
        .await;
    let t_task = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(WORKER),
            Some(json!({ "about": "board", "text": "Old feedback\nblocked then reopened" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/board-feedback",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(
        t.patch(
            WORKER,
            &t_task,
            json!({ "status": "blocked", "blocked_reason": "waiting" })
        )
        .await
        .0,
        200
    );
    let g_task = t.task(WORKER, "alpha", "Old task completed later").await;
    assert_eq!(t.claim(WORKER, &g_task).await.0, 200);
    let hk_task = t.task(WORKER, "alpha", "Old task with answered ask").await;
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(WORKER),
            Some(json!({
                "board": "alpha",
                "task": hk_task,
                "agent": WORKER,
                "kind": "decision",
                "question": "Approve? Reason: design",
                "options": ["Yes", "No"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();

    // Advance 6 days so `task.created_at` is 518,400s old.
    t.advance(TimeDelta::days(6));
    t.register(WORKER, Some(repo), None).await;

    async fn run_direct(
        t: &T,
        tok: &str,
        task_id: &str,
        kind: &str,
        terminal: &str,
    ) -> Option<i64> {
        let (s, run) = send_as(
            t,
            tok,
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_id,
                "kind": kind,
                "device": "mac-fallback",
                "runner": "acp"
            })),
        )
        .await;
        assert_eq!(s, 200, "{kind}: {run}");
        let run_id = run["id"].as_str().unwrap().to_owned();
        // Confirm `runs.ready_at` is NULL for externally created runs.
        let stored_ready: Option<i64> = t
            .state
            .db()
            .read(t.state.now(), t.state.settings(), |cx| {
                Ok(cx
                    .db
                    .query_row("SELECT ready_at FROM runs WHERE id = ?1", [&run_id], |r| {
                        r.get(0)
                    })?)
            })
            .unwrap();
        assert_eq!(
            stored_ready, None,
            "POST /v1/runs should exercise last_ready_ms_for_run_inner fallback"
        );
        if terminal == "succeeded" {
            let (s, v) = send_as(
                t,
                tok,
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                None,
                Some(json!({ "state": "running" })),
            )
            .await;
            assert_eq!(s, 200, "{kind}: {v}");
        }
        let (s, v) = send_as(
            t,
            tok,
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": terminal })),
        )
        .await;
        assert_eq!(s, 200, "{kind}: {v}");
        t.state
            .db()
            .read(t.state.now(), t.state.settings(), |cx| {
                Ok(cx.db.query_row(
                    "SELECT ready_to_leased_secs FROM run_outcomes WHERE run_id = ?1",
                    [&run_id],
                    |r| r.get::<_, Option<i64>>(0),
                )?)
            })
            .unwrap()
    }

    // 1. Verdict: mark old task as `proposal = true`, wait 15s -> 15s; then retry after failed
    //    verdict run 20s later -> 20s.
    assert_eq!(
        t.patch(WORKER, &v_task, json!({ "proposal": true }))
            .await
            .0,
        200
    );
    t.advance(TimeDelta::seconds(15));
    assert_eq!(
        run_direct(&t, &tok, &v_task, "verdict", "failed").await,
        Some(15)
    );
    t.advance(TimeDelta::seconds(20));
    assert_eq!(
        run_direct(&t, &tok, &v_task, "verdict", "succeeded").await,
        Some(20)
    );

    // 2. Triage: reopen blocked feedback task to `open`, wait 18s -> 18s; then retry after
    //    failed triage run 22s later -> 22s.
    assert_eq!(
        t.patch(WORKER, &t_task, json!({ "status": "open" }))
            .await
            .0,
        200
    );
    t.advance(TimeDelta::seconds(18));
    assert_eq!(
        run_direct(&t, &tok, &t_task, "triage", "failed").await,
        Some(18)
    );
    t.advance(TimeDelta::seconds(22));
    assert_eq!(
        run_direct(&t, &tok, &t_task, "triage", "succeeded").await,
        Some(22)
    );

    // 3. Goal: complete old task (`task_done`), wait 14s -> 14s; then retry after failed goal
    //    run 16s later -> 16s.
    let (s, v) = t
        .done(
            WORKER,
            &g_task,
            json!([{ "kind": "artifact", "value": "shipped" }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.advance(TimeDelta::seconds(14));
    assert_eq!(
        run_direct(&t, &tok, &g_task, "goal", "failed").await,
        Some(14)
    );
    t.advance(TimeDelta::seconds(16));
    assert_eq!(
        run_direct(&t, &tok, &g_task, "goal", "succeeded").await,
        Some(16)
    );

    // 4. Housekeeping: answer ask on old task (`ask_answered`), wait 11s -> 11s; then retry
    //    after failed housekeeping run 13s later -> 13s.
    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "Yes" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.advance(TimeDelta::seconds(11));
    assert_eq!(
        run_direct(&t, &tok, &hk_task, "housekeeping", "failed").await,
        Some(11)
    );
    t.advance(TimeDelta::seconds(13));
    assert_eq!(
        run_direct(&t, &tok, &hk_task, "housekeeping", "succeeded").await,
        Some(13)
    );
}

#[tokio::test]
async fn record_run_outcome_derives_ci_runs_before_merge_and_populates_scheduler_stats() {
    use rusqlite::OptionalExtension as _;

    let t = T::new();
    t.register(WORKER, Some(REPO), None).await;
    t.register("t3:reviewer", Some(REPO), None).await;
    autopilot_board(&t, "alpha", &[REPO], 4).await;

    let read_ci_runs = |run_id: &str| -> Option<i64> {
        t.state
            .db()
            .read(t.state.now(), t.state.settings(), |cx| {
                Ok(cx
                    .db
                    .query_row(
                        "SELECT ci_runs_before_merge FROM run_outcomes WHERE run_id = ?1",
                        [run_id],
                        |r| r.get::<_, Option<i64>>(0),
                    )
                    .optional()?
                    .flatten())
            })
            .unwrap()
    };

    // 1. Single-push PR merge: short `head:` prefix in review note and full uppercase
    //    `pr_head_sha` / `head_oid` across runs deduplicate to 1.
    let task1 = t.task(WORKER, "alpha", "Single-push PR").await;
    let rev1 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task1,
                "kind": "review",
                "device": "mac",
                "runner": "acp",
                "agent_id": "t3:reviewer",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "POST",
        &format!("/v1/tasks/{task1}/notes"),
        Some("t3:reviewer"),
        Some(json!({
            "agent": "t3:reviewer",
            "kind": "decision",
            "text": "review: pass. Clean.\nhead: aaaa11112222\npr: https://github.com/o/r/pull/101"
        })),
    )
    .await;
    t.ok(
        "PATCH",
        &format!("/v1/runs/{rev1}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": { "head_oid": "aaaa111122223333444455556666777788889999" }
        })),
    )
    .await;
    let m1 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task1,
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m1}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "status": "merged_and_done",
                "pr_url": "https://github.com/o/r/pull/101",
                "pr_head_sha": "AAAA111122223333444455556666777788889999",
                "merge_commit": "0000111122223333444455556666777788889999"
            }
        })),
    )
    .await;
    assert_eq!(read_ci_runs(&m1), Some(1));

    // 2. Multi-SHA rework + update-branch PR merge: 4 distinct SHAs across pre-review bounce,
    //    review fail/pass notes, and final update-branch merge outcome (`prev_pr_head_sha`
    //    matches the review pass short SHA and does not double-count).
    let task2 = t.task(WORKER, "alpha", "Multi-SHA rework PR").await;
    let rev2_bounce = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task2,
                "kind": "review",
                "device": "mac",
                "runner": "acp",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{rev2_bounce}"),
        None,
        Some(json!({
            "state": "cancelled",
            "outcome": {
                "status": "failed_checks_bounced",
                "pr_url": "https://github.com/o/r/pull/102",
                "head_oid": "1111111111111111111111111111111111111111"
            }
        })),
    )
    .await;
    for note in [
        "review: fail. Missing test.\nhead: 222222222222\npr: https://github.com/o/r/pull/102",
        "review: pass. Fixed.\nhead: 333333333333\npr: https://github.com/o/r/pull/102",
    ] {
        let rev = t
            .ok(
                "POST",
                "/v1/runs",
                None,
                Some(json!({
                    "task_id": task2,
                    "kind": "review",
                    "device": "mac",
                    "runner": "acp",
                    "agent_id": "t3:reviewer",
                    "state": "running"
                })),
            )
            .await["id"]
            .as_str()
            .unwrap()
            .to_owned();
        t.ok(
            "POST",
            &format!("/v1/tasks/{task2}/notes"),
            Some("t3:reviewer"),
            Some(json!({ "agent": "t3:reviewer", "kind": "decision", "text": note })),
        )
        .await;
        t.ok(
            "PATCH",
            &format!("/v1/runs/{rev}"),
            None,
            Some(json!({ "state": "succeeded" })),
        )
        .await;
    }
    let m2 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task2,
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m2}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "status": "merged_and_done",
                "pr_url": "https://github.com/o/r/pull/102",
                "pr_head_sha": "4444444444444444444444444444444444444444",
                "prev_pr_head_sha": "3333333333333333333333333333333333333333"
            }
        })),
    )
    .await;
    assert_eq!(read_ci_runs(&m2), Some(4));

    // 3. Two-stage after-merge deploy: `awaiting_after_merge` does not record ci_runs_before_merge,
    //    and a deferred `after-merge` run storing the main merge commit in `pr_head_sha` must NOT
    //    inflate the PR's CI run count when the final `after-merge` deploy closes the task.
    let task3 = t.task(WORKER, "alpha", "After-merge deploy PR").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{task3}/notes"),
        Some("t3:reviewer"),
        Some(json!({
            "agent": "t3:reviewer",
            "kind": "decision",
            "text": "review: pass. Clean.\nhead: 555555555555\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/o/r/pull/103"
        })),
    )
    .await;
    let m3_stage1 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task3,
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m3_stage1}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "status": "awaiting_after_merge",
                "pr_url": "https://github.com/o/r/pull/103",
                "pr_head_sha": "5555555555555555555555555555555555555555",
                "merge_commit": "9999999999999999999999999999999999999999"
            }
        })),
    )
    .await;
    assert_eq!(read_ci_runs(&m3_stage1), None);

    let m3_am_def = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task3,
                "kind": "merge",
                "title": format!("after-merge {task3} After-merge deploy PR"),
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m3_am_def}"),
        None,
        Some(json!({
            "state": "cancelled",
            "outcome": {
                "status": "deferred",
                "reason": "waiting for main CI `image` job on 9999999999999999999999999999999999999999",
                "pr_head_sha": "9999999999999999999999999999999999999999"
            }
        })),
    )
    .await;

    let m3_stage2 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task3,
                "kind": "merge",
                "title": format!("after-merge {task3} After-merge deploy PR"),
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m3_stage2}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "status": "merged_and_done",
                "pr_url": "https://github.com/o/r/pull/103",
                "pr_head_sha": "5555555555555555555555555555555555555555",
                "merge_commit": "9999999999999999999999999999999999999999"
            }
        })),
    )
    .await;
    assert_eq!(read_ci_runs(&m3_stage2), Some(1));

    // 4. PR-backed via `pr` evidence with zero observed SHAs -> floor of 1.
    let task4 = t.task(WORKER, "alpha", "Evidence-only PR").await;
    let (s, v) = t
        .done(
            WORKER,
            &task4,
            json!([{ "kind": "pr", "value": "https://github.com/o/r/pull/104" }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let m4 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task4,
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m4}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": { "status": "merged_and_done" }
        })),
    )
    .await;
    assert_eq!(read_ci_runs(&m4), Some(1));

    // 5. Explicit caller `ci_runs_before_merge` override is preserved.
    let task5 = t.task(WORKER, "alpha", "Explicit override PR").await;
    let m5 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task5,
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m5}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": {
                "status": "merged_and_done",
                "pr_url": "https://github.com/o/r/pull/105",
                "pr_head_sha": "6666666666666666666666666666666666666666",
                "ci_runs_before_merge": 7
            }
        })),
    )
    .await;
    assert_eq!(read_ci_runs(&m5), Some(7));

    // 6. `pr: none` merge leaves `ci_runs_before_merge` as NULL (`None`).
    let task6 = t.task(WORKER, "alpha", "No-PR merge").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{task6}/notes"),
        Some("t3:reviewer"),
        Some(json!({
            "agent": "t3:reviewer",
            "kind": "decision",
            "text": "review: pass. Verified.\npr: none"
        })),
    )
    .await;
    let (s, v) = t
        .done(
            WORKER,
            &task6,
            json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let m6 = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task6,
                "kind": "merge",
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "PATCH",
        &format!("/v1/runs/{m6}"),
        None,
        Some(json!({
            "state": "succeeded",
            "outcome": { "status": "merged_and_done", "pr_url": null }
        })),
    )
    .await;
    assert_eq!(read_ci_runs(&m6), None);

    // Verify `GET /v1/stats/scheduler` averages [1, 4, 1, 1, 7] = 14 / 5 = 2.8 (excluding pr: none).
    let stats: board_proto::SchedulerStats =
        serde_json::from_value(t.ok("GET", "/v1/stats/scheduler?days=7", None, None).await)
            .unwrap();
    let avg = stats
        .avg_ci_runs_before_merge
        .expect("avg_ci_runs_before_merge must be non-null");
    assert!(
        (avg - 2.8).abs() < 1e-6,
        "expected avg_ci_runs_before_merge == 2.8, got {avg}"
    );
}
