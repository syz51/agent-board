use chrono::TimeDelta;
use serde_json::json;

use super::{REPO, T, iso};
use crate::clock::Clock;

#[tokio::test]
async fn host_health_round_trip_merges_collectors_prunes_samples_and_separates_watchdog() {
    let t = T::new();

    // Non-user device `mac` cannot push health for another host.
    let (status, code, _) = t
        .fail(
            "POST",
            "/v1/hosts/other-host/health",
            None,
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert_eq!((status, code.as_str()), (403, "forbidden"));

    // Device `mac` pushes its own host metrics.
    let ack = t
        .ok(
            "POST",
            "/v1/hosts/mac/health",
            None,
            Some(json!({
                "collector": "host",
                "ttl_secs": 180,
                "os": "macos",
                "arch": "arm64",
                "uptime_secs": 86400,
                "resources": {
                    "cpu_pct": 22.5,
                    "load_1m": 1.4,
                    "mem_used_gib": 10.0,
                    "mem_total_gib": 16.0,
                    "disk_used_gib": 120.0,
                    "disk_total_gib": 250.0,
                    "disk_free_gib": 130.0
                },
                "versions": { "board": "deadbeef1234", "app": "1.2.3" },
                "services": [
                    { "name": "dev.board.watch", "kind": "launchd", "state": "running", "pid": 42 }
                ]
            })),
        )
        .await;
    assert_eq!(ack["host"], "mac");
    assert_eq!(ack["recorded_sample"], true);

    // User token can push an external monitoring bridge collector for the same host without
    // clobbering the `"host"` collector's resources or services.
    let (status, ack2) = t
        .as_user(
            "POST",
            "/v1/hosts/mac/health",
            Some(json!({
                "collector": "prometheus",
                "ttl_secs": 300,
                "storage": [
                    { "name": "shared-bucket", "backend": "s3", "used_gib": 40.5, "quota_gib": 50.0, "warn_pct": 80.0 }
                ],
                "backups": [
                    { "target": "pg-daily", "state": "ok", "last_success_at": iso(t.clock.now()), "sla_secs": 86400 }
                ],
                "certs": [
                    { "name": "api-tls", "kind": "tls", "expires_at": iso(t.clock.now() + TimeDelta::days(30)), "warn_days": 14, "ok": true }
                ],
                "alerts": [
                    { "name": "Watchdog", "severity": "info", "summary": "Alert pipeline alive", "is_watchdog": true }
                ],
                "vault": { "reachable": true, "sealed": false, "audit_ok": true, "agents_running": 2 },
                "ci": { "poller_fresh": true, "webhook_errors": 0, "runners_online": 2, "egress_ok": true }
            })),
        )
        .await;
    assert!(status.is_success(), "{status} {ack2}");

    // Read overview: Watchdog is separated (0 firing alerts, watchdog_ok = true), both
    // collectors merged cleanly, and server commit skew is detected when versions differ.
    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(overview["incidents"]["firing_alerts"], 0);
    assert_eq!(overview["incidents"]["watchdog_ok"], true);
    assert_eq!(overview["hosts"].as_array().unwrap().len(), 1);
    let h = &overview["hosts"][0];
    assert_eq!(h["host"], "mac");
    assert_eq!(h["status"], "online");
    assert_eq!(h["collectors"], json!(["host", "prometheus"]));
    assert_eq!(h["resources"]["cpu_pct"], 22.5);
    assert_eq!(h["services"][0]["name"], "dev.board.watch");
    assert_eq!(overview["storage"][0]["name"], "shared-bucket");
    assert_eq!(overview["backups"][0]["target"], "pg-daily");
    assert_eq!(overview["certs"][0]["name"], "api-tls");
    assert_eq!(overview["vault"][0]["sealed"], false);
    assert_eq!(overview["ci"][0]["runners_online"], 2);

    // Steady-state tick (only cpu_pct changes) emits no extra `host_health_updated` event.
    let before_events = t.event_types(0).await;
    let health_events_before = before_events
        .iter()
        .filter(|e| e.as_str() == "host_health_updated")
        .count();
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({
            "collector": "host",
            "ttl_secs": 180,
            "resources": { "cpu_pct": 35.0 },
            "versions": { "board": "deadbeef1234", "app": "1.2.3" },
            "services": [
                { "name": "dev.board.watch", "kind": "launchd", "state": "running", "pid": 42 }
            ]
        })),
    )
    .await;
    let after_events = t.event_types(0).await;
    let health_events_after = after_events
        .iter()
        .filter(|e| e.as_str() == "host_health_updated")
        .count();
    assert_eq!(health_events_before, health_events_after);

    // Advancing past 30 days prunes old hourly samples when a new sample arrives.
    assert_eq!(t.count("SELECT COUNT(*) FROM host_health_samples"), 1);
    t.advance(TimeDelta::days(31));
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({
            "collector": "host",
            "ttl_secs": 180,
            "resources": { "cpu_pct": 12.0 }
        })),
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM host_health_samples"), 1);

    // Advancing past ttl_secs marks the host stale in overview.
    t.advance(TimeDelta::seconds(200));
    let stale_overview = t.ok("GET", "/v1/health/overview", None, None).await;
    assert_eq!(stale_overview["hosts"][0]["status"], "stale");
    assert_eq!(stale_overview["incidents"]["stale_hosts"], 1);
    assert_eq!(stale_overview["posture"], "degraded");
}

#[tokio::test]
async fn schedules_ring_buffer_pruning_filtering_and_overdue_clock() {
    let t = T::new();
    let base = t.clock.now();

    // Push 2 custom jobs + 1 OS job for `mac` / `launchd`.
    let ack = t
        .ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "com.example.backup",
                        "name": "Hourly backup",
                        "category": "backup",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "StartInterval=3600",
                        "expected_interval_secs": 3600,
                        "state": "ok",
                        "last_run_at": iso(base),
                        "next_run_at": iso(base + TimeDelta::hours(1)),
                        "last_exit_code": 0,
                        "run_count": 10
                    },
                    {
                        "id": "com.example.weekly",
                        "name": "Weekly audit",
                        "category": "agent_ops",
                        "enabled": true,
                        "schedule_human": "Weekly",
                        "schedule_raw": "StartCalendarInterval=Sun 09:00",
                        "state": "failing",
                        "last_run_at": iso(base),
                        "last_exit_code": 1,
                        "run_count": 3,
                        "last_error": "script exited 1: missing token"
                    },
                    {
                        "id": "apt-daily",
                        "name": "APT daily",
                        "category": "os",
                        "enabled": true,
                        "schedule_human": "Daily",
                        "schedule_raw": "OnCalendar=daily",
                        "state": "ok",
                        "last_run_at": iso(base),
                        "last_exit_code": 0
                    }
                ]
            })),
        )
        .await;
    assert_eq!(ack["upserted"], 3);
    assert_eq!(ack["pruned"], 0);
    assert_eq!(ack["history_recorded"], 3);

    // Default GET /v1/schedules hides OS timers and sorts problems first.
    let list = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(list["summary"]["total"], 2);
    assert_eq!(list["summary"]["failing"], 1);
    assert_eq!(list["summary"]["ok"], 1);
    assert_eq!(list["summary"]["os_hidden"], 1);
    let jobs = list["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0]["id"], "com.example.weekly");
    assert_eq!(jobs[1]["id"], "com.example.backup");

    // include_os=1 reveals the OS job.
    let with_os = t.ok("GET", "/v1/schedules?include_os=1", None, None).await;
    assert_eq!(with_os["jobs"].as_array().unwrap().len(), 3);
    assert_eq!(with_os["summary"]["os_hidden"], 0);

    // Ring buffer caps history at 30 entries per job_key.
    for i in 1..=35_u64 {
        t.advance(TimeDelta::minutes(1));
        let now = t.clock.now();
        t.ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "com.example.backup",
                        "name": "Hourly backup",
                        "category": "backup",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "StartInterval=3600",
                        "expected_interval_secs": 3600,
                        "state": "ok",
                        "last_run_at": iso(now),
                        "next_run_at": iso(now + TimeDelta::hours(1)),
                        "last_exit_code": 0,
                        "run_count": 10 + i
                    }
                ]
            })),
        )
        .await;
    }

    // The 2 omitted jobs (`com.example.weekly`, `apt-daily`) were pruned on the first batch.
    let after_prune = t.ok("GET", "/v1/schedules?include_os=1", None, None).await;
    assert_eq!(after_prune["jobs"].as_array().unwrap().len(), 1);

    let history = t
        .ok(
            "GET",
            "/v1/schedules/mac:launchd:com.example.backup/history",
            None,
            None,
        )
        .await;
    let entries = history["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 30);
    assert_eq!(entries[0]["run_count"], 45);
    assert_eq!(entries[29]["run_count"], 16);

    // Advancing clock past next_run_at + grace (900s for 3600s interval) dynamically marks job overdue.
    t.advance(TimeDelta::minutes(80));
    let overdue_list = t
        .ok("GET", "/v1/schedules?status=overdue", None, None)
        .await;
    assert_eq!(overdue_list["summary"]["overdue"], 1);
    assert_eq!(overdue_list["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(overdue_list["jobs"][0]["state"], "overdue");
}

#[tokio::test]
async fn health_overview_aggregates_tokens_leases_goal_cooldowns_and_upcoming_not_before() {
    let t = T::new();
    t.board("app", &[REPO]).await;
    t.register("t3:worker", Some(REPO), Some("main")).await;

    // Set goal_review_every_secs on `app` and create a task with future not_before.
    t.ok(
        "PATCH",
        "/v1/boards/app",
        None,
        Some(json!({ "autopilot": true, "goal_review_every_secs": 21600 })),
    )
    .await;
    let future_not_before = t.clock.now() + TimeDelta::days(5);
    t.task_with(
        "t3:worker",
        json!({
            "board": "app",
            "title": "Rotate service token",
            "not_before": iso(future_not_before),
        }),
    )
    .await;

    // Seed a managed run + run_outcomes with token counts.
    let now_ms = t.clock.now().timestamp_millis();
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, agent_id, state, cost_units, \
             outcome_json, created_at, started_at, ended_at, updated_at) \
         VALUES ('run-tok-1', 'app', 'worker', 'managed', 'mac', 'acp', 't3:worker', 'succeeded', 2, \
                 '{{\"model\":\"gemini-4-neon\"}}', {now_ms}, {now_ms}, {now_ms}, {now_ms}); \
         INSERT INTO run_outcomes (run_id, board, device, kind, terminal_state, tokens_in, \
             cached_tokens, tokens_out, reasoning_tokens, recorded_at) \
         VALUES ('run-tok-1', 'app', 'mac', 'worker', 'succeeded', 100000, 90000, 5000, 1200, {now_ms});"
    ));

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(overview["tokens"]["runs_with_tokens"], 1);
    assert_eq!(overview["tokens"]["tokens_in"], 100_000);
    assert_eq!(overview["tokens"]["cached_tokens"], 90_000);
    assert_eq!(overview["tokens"]["billable_in"], 10_000);
    assert_eq!(overview["tokens"]["tokens_out"], 5_000);
    assert_eq!(overview["tokens"]["reasoning_tokens"], 1_200);
    assert!((overview["tokens"]["cache_hit_rate"].as_f64().unwrap() - 0.9).abs() < 1e-6);
    assert_eq!(overview["tokens"]["by_board"][0]["key"], "app");
    assert_eq!(overview["tokens"]["by_model"][0]["key"], "gemini-4-neon");
    assert_eq!(overview["tokens"]["daily"].as_array().unwrap().len(), 1);
    assert_eq!(overview["factory"]["goal_cooldowns"][0]["board"], "app");
    assert_eq!(overview["certs"][0]["kind"], "task_not_before");
}

#[tokio::test]
async fn rejects_protocol_relative_deep_links_and_preserves_host_collector_precedence() {
    let t = T::new();

    // Protocol-relative `//` deep_link must be rejected.
    let (status, code, _) = t
        .fail(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "launchd",
                "jobs": [{
                    "id": "bad.link",
                    "name": "Bad link",
                    "schedule_human": "Hourly",
                    "state": "ok",
                    "deep_link": "//attacker.example/phish"
                }]
            })),
        )
        .await;
    assert_eq!((status, code.as_str()), (400, "invalid"));

    // Primary `"host"` collector fields must not be clobbered by secondary collectors.
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({
            "collector": "host",
            "ttl_secs": 300,
            "os": "macos",
            "arch": "arm64",
            "uptime_secs": 1000,
            "versions": {"board": "primary-sha"}
        })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({
            "collector": "prometheus",
            "ttl_secs": 300,
            "os": "linux",
            "arch": "amd64",
            "uptime_secs": 5,
            "versions": {"board": "secondary-sha", "prom": "2.55"}
        })),
    )
    .await;

    let overview = t.ok("GET", "/v1/health/overview", None, None).await;
    let host = &overview["hosts"][0];
    assert_eq!(host["os"], "macos");
    assert_eq!(host["arch"], "arm64");
    assert_eq!(host["uptime_secs"], 1000);
    assert_eq!(host["versions"]["board"], "primary-sha");
    assert_eq!(host["versions"]["prom"], "2.55");
}

#[tokio::test]
async fn launchd_silent_start_interval_tracks_run_count_and_detects_real_stalls() {
    let t = T::new();
    let base = t.clock.now();
    let stale_mtime = base - TimeDelta::hours(10);
    let stale_next = stale_mtime + TimeDelta::minutes(10);

    let post_silent = |runs: u64, state: &str| {
        json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.disk-alert",
                "name": "com.example.disk-alert",
                "category": "monitoring",
                "enabled": true,
                "schedule_human": "Every 10m",
                "schedule_raw": "StartInterval=600",
                "expected_interval_secs": 600,
                "state": state,
                "last_run_at": iso(stale_mtime),
                "next_run_at": iso(stale_next),
                "last_exit_code": 0,
                "run_count": runs
            }]
        })
    };

    // 1. First report with stale log mtime & stale next_run_at (simulating an older collector)
    //    must NOT falsely flag overdue; server starts a 1-interval observation window.
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(post_silent(69, "ok")),
    )
    .await;
    let list = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(list["summary"]["overdue"], 0);
    assert_eq!(list["summary"]["ok"], 1);
    assert_eq!(list["jobs"][0]["state"], "ok");
    assert_eq!(
        list["jobs"][0]["next_run_at"],
        iso(base + TimeDelta::minutes(10))
    );

    // Steady-state poll (same run_count=69) emits no spurious event or history entry.
    t.advance(TimeDelta::minutes(1));
    let events_before = t.event_types(0).await.len();
    let ack_steady = t
        .ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(post_silent(69, "ok")),
        )
        .await;
    assert_eq!(ack_steady["history_recorded"], 0);
    assert_eq!(t.event_types(0).await.len(), events_before);

    // 2. Job runs silently (runs 69 -> 70) while stdout/stderr mtime stays stale:
    //    server advances last_run_at, next_run_at, and history timestamp to `now`.
    t.advance(TimeDelta::minutes(7));
    let run70_at = t.clock.now();
    let ack70 = t
        .ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(post_silent(70, "ok")),
        )
        .await;
    assert_eq!(ack70["history_recorded"], 1);
    let list70 = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(list70["jobs"][0]["state"], "ok");
    assert_eq!(list70["jobs"][0]["last_run_at"], iso(run70_at));
    assert_eq!(
        list70["jobs"][0]["next_run_at"],
        iso(run70_at + TimeDelta::minutes(10))
    );

    let hist70 = t
        .ok(
            "GET",
            "/v1/schedules/mac:launchd:com.example.disk-alert/history",
            None,
            None,
        )
        .await;
    assert_eq!(hist70["entries"][0]["run_count"], 70);
    assert_eq!(hist70["entries"][0]["at"], iso(run70_at));

    // 3. Subsequent poll with unchanged runs=70 and stale mtime must NOT regress last_run_at
    //    or slide next_run_at forward.
    t.advance(TimeDelta::minutes(2));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(post_silent(70, "ok")),
    )
    .await;
    let list_after_poll = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(list_after_poll["jobs"][0]["state"], "ok");
    assert_eq!(list_after_poll["jobs"][0]["last_run_at"], iso(run70_at));
    assert_eq!(
        list_after_poll["jobs"][0]["next_run_at"],
        iso(run70_at + TimeDelta::minutes(10))
    );

    // 4. Real stall: advance past 10m interval + 150s grace while polling with stuck runs=70.
    //    The job MUST flip to overdue.
    t.advance(TimeDelta::minutes(12));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(post_silent(70, "ok")),
    )
    .await;
    let stalled = t
        .ok("GET", "/v1/schedules?status=overdue", None, None)
        .await;
    assert_eq!(stalled["summary"]["overdue"], 1);
    assert_eq!(stalled["jobs"][0]["id"], "com.example.disk-alert");
    assert_eq!(stalled["jobs"][0]["state"], "overdue");

    // 5. Recovery: runs increments 70 -> 71 silently -> immediately returns to ok.
    t.advance(TimeDelta::minutes(1));
    let run71_at = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(post_silent(71, "ok")),
    )
    .await;
    let recovered = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(recovered["summary"]["overdue"], 0);
    assert_eq!(recovered["jobs"][0]["state"], "ok");
    assert_eq!(recovered["jobs"][0]["last_run_at"], iso(run71_at));

    // 6. Host reboot / launchctl reload resets runs 71 -> 1 after running at load.
    t.advance(TimeDelta::minutes(5));
    let reboot_run_at = t.clock.now();
    let ack_reset = t
        .ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(post_silent(1, "ok")),
        )
        .await;
    assert_eq!(ack_reset["history_recorded"], 1);
    let after_reset = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(after_reset["jobs"][0]["state"], "ok");
    assert_eq!(after_reset["jobs"][0]["last_run_at"], iso(reboot_run_at));
    assert_eq!(
        after_reset["jobs"][0]["next_run_at"],
        iso(reboot_run_at + TimeDelta::minutes(10))
    );
}

#[tokio::test]
async fn launchd_migrated_row_heals_once_noisy_preserves_mtime_and_t3_stays_authoritative() {
    let t = T::new();
    let base = t.clock.now();
    let stale_ms = (base - TimeDelta::days(3)).timestamp_millis();
    let stale_next_ms = (base - TimeDelta::days(3) + TimeDelta::hours(1)).timestamp_millis();
    let now_ms = base.timestamp_millis();

    // Seed a pre-migration-0039 row (run_count_observed_at IS NULL) with stale mtime/next_run_at.
    t.exec(&format!(
        "INSERT INTO scheduled_jobs ( \
             job_key, host, source, job_id, name, category, enabled, \
             schedule_human, schedule_raw, expected_interval_secs, state, \
             last_run_at, next_run_at, last_exit_code, run_count, run_count_observed_at, \
             reported_at, updated_at \
         ) VALUES ( \
             'mac:launchd:com.example.sync', 'mac', 'launchd', 'com.example.sync', \
             'com.example.sync', 'agent_ops', 1, 'Hourly', 'StartInterval=3600', 3600, \
             'ok', {stale_ms}, {stale_next_ms}, 0, 301, NULL, {now_ms}, {now_ms} \
         );"
    ));

    // Before the first post-migration report, the seeded row evaluates as overdue.
    let before = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(before["jobs"][0]["state"], "overdue");

    // First post-migration poll with unchanged runs=301 heals the baseline ONCE.
    t.advance(TimeDelta::minutes(1));
    let heal_at = t.clock.now();
    let stale_payload = json!({
        "source": "launchd",
        "jobs": [{
            "id": "com.example.sync",
            "name": "com.example.sync",
            "category": "agent_ops",
            "enabled": true,
            "schedule_human": "Hourly",
            "schedule_raw": "StartInterval=3600",
            "expected_interval_secs": 3600,
            "state": "ok",
            "last_run_at": iso(base - TimeDelta::days(3)),
            "next_run_at": iso(base - TimeDelta::days(3) + TimeDelta::hours(1)),
            "last_exit_code": 0,
            "run_count": 301
        }]
    });
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(stale_payload.clone()),
    )
    .await;
    let healed = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(healed["jobs"][0]["state"], "ok");
    assert_eq!(
        healed["jobs"][0]["next_run_at"],
        iso(heal_at + TimeDelta::hours(1))
    );

    // Polling repeatedly for 80 minutes with stuck runs=301 must NOT slide the healed deadline:
    // after 60m + 15m grace, it MUST become overdue.
    for _ in 0..4 {
        t.advance(TimeDelta::minutes(20));
        t.ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(stale_payload.clone()),
        )
        .await;
    }
    let still_stuck = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(still_stuck["jobs"][0]["state"], "overdue");

    // Silent `running -> ok` transition records `ok` at `reported_at` (after `running`), not stale mtime.
    t.advance(TimeDelta::minutes(1));
    let started_at = t.clock.now();
    let mut running_payload = stale_payload.clone();
    running_payload["jobs"][0]["state"] = json!("running");
    running_payload["jobs"][0]["run_count"] = json!(302);
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(running_payload),
    )
    .await;
    t.advance(TimeDelta::minutes(3));
    let finished_at = t.clock.now();
    let mut done_payload = stale_payload;
    done_payload["jobs"][0]["run_count"] = json!(302);
    t.ok("POST", "/v1/hosts/mac/schedules", None, Some(done_payload))
        .await;
    let hist = t
        .ok(
            "GET",
            "/v1/schedules/mac:launchd:com.example.sync/history",
            None,
            None,
        )
        .await;
    assert_eq!(hist["entries"][0]["state"], "ok");
    assert_eq!(hist["entries"][0]["at"], iso(finished_at));
    assert_eq!(hist["entries"][1]["state"], "running");
    assert_eq!(hist["entries"][1]["at"], iso(started_at));

    // Noisy launchd job: fresh log mtime is preserved exactly instead of overwritten with reported_at.
    t.advance(TimeDelta::minutes(1));
    let noisy_run_at = t.clock.now() - TimeDelta::seconds(30);
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.noisy",
                "name": "Noisy sync",
                "category": "sync",
                "enabled": true,
                "schedule_human": "Every 30m",
                "schedule_raw": "StartInterval=1800",
                "expected_interval_secs": 1800,
                "state": "ok",
                "last_run_at": iso(noisy_run_at),
                "next_run_at": iso(noisy_run_at + TimeDelta::minutes(30)),
                "last_exit_code": 0,
                "run_count": 10
            }]
        })),
    )
    .await;
    t.advance(TimeDelta::minutes(30));
    let noisy_run2_at = t.clock.now() - TimeDelta::seconds(12);
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.noisy",
                "name": "Noisy sync",
                "category": "sync",
                "enabled": true,
                "schedule_human": "Every 30m",
                "schedule_raw": "StartInterval=1800",
                "expected_interval_secs": 1800,
                "state": "ok",
                "last_run_at": iso(noisy_run2_at),
                "next_run_at": iso(noisy_run2_at + TimeDelta::minutes(30)),
                "last_exit_code": 0,
                "run_count": 11
            }]
        })),
    )
    .await;
    let noisy_list = t
        .ok("GET", "/v1/schedules?q=com.example.noisy", None, None)
        .await;
    assert_eq!(noisy_list["jobs"][0]["last_run_at"], iso(noisy_run2_at));
    assert_eq!(
        noisy_list["jobs"][0]["next_run_at"],
        iso(noisy_run2_at + TimeDelta::minutes(30))
    );

    // Non-launchd (T3) jobs keep authoritative timestamps and flag overdue immediately on first report.
    let t3_now = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "t3",
            "jobs": [{
                "id": "sched-t3-late",
                "name": "Late T3 task",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "{\"type\":\"interval\",\"everyMs\":3600000}",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(t3_now - TimeDelta::hours(4)),
                "next_run_at": iso(t3_now - TimeDelta::hours(3)),
                "run_count": 5
            }]
        })),
    )
    .await;
    let t3_list = t.ok("GET", "/v1/schedules?source=t3", None, None).await;
    assert_eq!(t3_list["jobs"][0]["state"], "overdue");
}

#[tokio::test]
async fn launchd_review_regressions_combo_stall_disabled_reenable_and_multi_run_burst() {
    let t = T::new();
    let base = t.clock.now();
    let far_cal = base + TimeDelta::days(5);
    let stale_mtime = base - TimeDelta::days(3);

    // 1. Combined StartInterval (3600s) + StartCalendarInterval (far future):
    //    silent run must pick min(far_cal, now + 1h) = now + 1h, and when stalled past 1h + grace
    //    the far-future calendar fallback must NOT push next_run_at forward and mask overdue.
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.combo",
                "name": "Combo job",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly Mon 09:00",
                "schedule_raw": "StartInterval=3600; StartCalendarInterval={\"Hour\":9,\"Minute\":0,\"Weekday\":1}",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(stale_mtime),
                "next_run_at": iso(far_cal),
                "last_exit_code": 0,
                "run_count": 10
            }]
        })),
    )
    .await;
    let combo1 = t
        .ok("GET", "/v1/schedules?q=com.example.combo", None, None)
        .await;
    assert_eq!(
        combo1["jobs"][0]["next_run_at"],
        iso(base + TimeDelta::hours(1))
    );

    // Silent run bumps runs 10 -> 11: next_run_at must be run11_at + 1h, not far_cal.
    t.advance(TimeDelta::minutes(50));
    let run11_at = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.combo",
                "name": "Combo job",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly Mon 09:00",
                "schedule_raw": "StartInterval=3600; StartCalendarInterval={\"Hour\":9,\"Minute\":0,\"Weekday\":1}",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(stale_mtime),
                "next_run_at": iso(far_cal),
                "last_exit_code": 0,
                "run_count": 11
            }]
        })),
    )
    .await;
    let combo2 = t
        .ok("GET", "/v1/schedules?q=com.example.combo", None, None)
        .await;
    assert_eq!(
        combo2["jobs"][0]["next_run_at"],
        iso(run11_at + TimeDelta::hours(1))
    );

    // Stall past run11_at + 1h + 15m grace while collector keeps sending far_cal:
    // pinned deadline must NOT slide to far_cal, so job transitions to overdue.
    t.advance(TimeDelta::minutes(65));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.combo",
                "name": "Combo job",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly Mon 09:00",
                "schedule_raw": "StartInterval=3600; StartCalendarInterval={\"Hour\":9,\"Minute\":0,\"Weekday\":1}",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(stale_mtime),
                "next_run_at": iso(far_cal),
                "last_exit_code": 0,
                "run_count": 11
            }]
        })),
    )
    .await;
    t.advance(TimeDelta::minutes(15));
    let combo_stalled = t
        .ok("GET", "/v1/schedules?q=com.example.combo", None, None)
        .await;
    assert_eq!(combo_stalled["jobs"][0]["state"], "overdue");
    assert_eq!(
        combo_stalled["jobs"][0]["next_run_at"],
        iso(run11_at + TimeDelta::hours(1))
    );

    // 2. Disabled launchd job with run_count > 0 must never fabricate next_run_at or emit
    //    spurious SSE events on poll 2, and re-enabling later must start a fresh window.
    let dis_payload = |enabled: bool, state: &str| {
        json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.toggle",
                "name": "Toggle job",
                "category": "monitoring",
                "enabled": enabled,
                "schedule_human": "Every 10m",
                "schedule_raw": "StartInterval=600",
                "expected_interval_secs": 600,
                "state": state,
                "last_run_at": iso(stale_mtime),
                "last_exit_code": 0,
                "run_count": 10
            }]
        })
    };
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(dis_payload(false, "disabled")),
    )
    .await;
    t.advance(TimeDelta::minutes(1));
    let events_before_dis2 = t.event_types(0).await.len();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(dis_payload(false, "disabled")),
    )
    .await;
    assert_eq!(t.event_types(0).await.len(), events_before_dis2);
    let dis_row = t
        .ok("GET", "/v1/schedules?q=com.example.toggle", None, None)
        .await;
    assert_eq!(dis_row["jobs"][0]["state"], "disabled");
    assert!(dis_row["jobs"][0].get("next_run_at").is_none());

    // Re-enable 2 hours later with unchanged run_count=10: must be ok with fresh 10m window.
    t.advance(TimeDelta::hours(2));
    let reenabled_at = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(dis_payload(true, "ok")),
    )
    .await;
    let reenabled = t
        .ok("GET", "/v1/schedules?q=com.example.toggle", None, None)
        .await;
    assert_eq!(reenabled["jobs"][0]["state"], "ok");
    assert_eq!(
        reenabled["jobs"][0]["next_run_at"],
        iso(reenabled_at + TimeDelta::minutes(10))
    );

    // 3. Multi-run burst (noisy run at T+60s followed by silent runs at T+120s..T+300s):
    //    when runs jumps 10 -> 15 at T+300s with log mtime stuck at T+60s, the server must
    //    anchor last_run_at to T+300s (not T+60s) so the active job is NOT falsely overdue.
    let burst_base = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.burst",
                "name": "Fast job",
                "category": "monitoring",
                "enabled": true,
                "schedule_human": "Every 1m",
                "schedule_raw": "StartInterval=60",
                "expected_interval_secs": 60,
                "state": "ok",
                "last_run_at": iso(burst_base),
                "next_run_at": iso(burst_base + TimeDelta::seconds(60)),
                "last_exit_code": 0,
                "run_count": 10
            }]
        })),
    )
    .await;
    t.advance(TimeDelta::seconds(300));
    let burst_now = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.burst",
                "name": "Fast job",
                "category": "monitoring",
                "enabled": true,
                "schedule_human": "Every 1m",
                "schedule_raw": "StartInterval=60",
                "expected_interval_secs": 60,
                "state": "ok",
                "last_run_at": iso(burst_base + TimeDelta::seconds(60)),
                "last_exit_code": 0,
                "run_count": 15
            }]
        })),
    )
    .await;
    let burst_row = t
        .ok("GET", "/v1/schedules?q=com.example.burst", None, None)
        .await;
    assert_eq!(burst_row["jobs"][0]["state"], "ok");
    assert_eq!(burst_row["jobs"][0]["last_run_at"], iso(burst_now));
    assert_eq!(
        burst_row["jobs"][0]["next_run_at"],
        iso(burst_now + TimeDelta::seconds(60))
    );
}

#[tokio::test]
async fn health_overview_posture_ignores_token_only_control_devices_and_exited_containers() {
    let t = T::new();

    // 1. Register a token-only control device (never sends a heartbeat, e.g. `mcp-http` or `*-user`).
    let (status, created) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mcp-http", "user": true })),
        )
        .await;
    assert!(status.is_success(), "{status} {created}");
    let (status, patched) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mcp-http",
            Some(json!({ "role": "control" })),
        )
        .await;
    assert!(status.is_success(), "{status} {patched}");

    // 2. Push fresh host telemetry with an exited historical container carrying stale health="unhealthy".
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({
            "collector": "host",
            "ttl_secs": 300,
            "containers": [{
                "name": "app.1.old-task",
                "image": "app:v1",
                "state": "exited",
                "health": "unhealthy",
                "status_text": "Exited (0) About an hour ago"
            }]
        })),
    )
    .await;

    // Overview must be healthy: neither the never-heartbeating control token nor the exited container
    // should poison posture.
    let overview = t.ok("GET", "/v1/health/overview", None, None).await;
    assert_eq!(overview["posture"], "healthy");
    assert!(
        overview.get("posture_reasons").is_none()
            || overview["posture_reasons"].as_array().unwrap().is_empty(),
        "unexpected posture_reasons: {overview:?}"
    );

    // 3. A running unhealthy container DOES degrade posture and names the cause in posture_reasons.
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({
            "collector": "host",
            "ttl_secs": 300,
            "containers": [{
                "name": "api-live",
                "image": "api:v2",
                "state": "running",
                "health": "unhealthy",
                "status_text": "Up 5 minutes (unhealthy)"
            }]
        })),
    )
    .await;
    let degraded = t.ok("GET", "/v1/health/overview", None, None).await;
    assert_eq!(degraded["posture"], "degraded");
    let reasons: Vec<&str> = degraded["posture_reasons"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(
        reasons
            .iter()
            .any(|r| r.contains("Unhealthy container on mac: api-live")),
        "expected unhealthy container reason, got {reasons:?}"
    );

    // 4. A heartbeating control device that goes offline DOES trigger Incident with a concrete reason.
    let (status, ctrl) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "ctrl-daemon" })),
        )
        .await;
    assert!(status.is_success(), "{status} {ctrl}");
    let (status, _) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/ctrl-daemon",
            Some(json!({ "role": "control" })),
        )
        .await;
    assert!(status.is_success());
    let now_ms = t.clock.now().timestamp_millis();
    let stale_ms = now_ms - 600_000;
    t.exec(&format!(
        "UPDATE devices SET heartbeat_at = {stale_ms} WHERE name = 'ctrl-daemon'"
    ));

    let incident = t.ok("GET", "/v1/health/overview", None, None).await;
    assert_eq!(incident["posture"], "incident");
    let inc_reasons: Vec<&str> = incident["posture_reasons"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(
        inc_reasons
            .iter()
            .any(|r| r.contains("Control host offline: ctrl-daemon")),
        "expected offline control reason, got {inc_reasons:?}"
    );
    assert!(
        !inc_reasons.iter().any(|r| r.contains("mcp-http")),
        "token-only control device must not appear in reasons: {inc_reasons:?}"
    );
}

#[tokio::test]
async fn sleepable_host_shows_asleep_without_degrading_posture_or_overdue_jobs() {
    let t = T::new();

    // Register a sleepable laptop runner and an always-on server host.
    let (status, _) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "laptop-pro" })),
        )
        .await;
    assert!(status.is_success());
    let (status, updated) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/laptop-pro",
            Some(json!({ "sleepable": true })),
        )
        .await;
    assert!(status.is_success(), "{status} {updated}");
    assert_eq!(updated["sleepable"], true);

    // Push initial health + schedule from laptop-pro at t=0.
    let (s, v) = t
        .as_user(
            "POST",
            "/v1/hosts/laptop-pro/health",
            Some(json!({
                "collector": "host",
                "ttl_secs": 300,
                "os": "macos",
                "versions": { "board": "old-commit-while-asleep" }
            })),
        )
        .await;
    assert!(s.is_success(), "{s} {v}");
    let t0 = t.clock.now();
    let (s, v) = t
        .as_user(
            "POST",
            "/v1/hosts/laptop-pro/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [{
                    "id": "com.example.sync",
                    "name": "com.example.sync",
                    "category": "sync",
                    "enabled": true,
                    "schedule_human": "Every 30m",
                    "schedule_raw": "StartInterval=1800",
                    "expected_interval_secs": 1800,
                    "state": "ok",
                    "last_run_at": t0,
                    "next_run_at": t0 + chrono::TimeDelta::minutes(30),
                    "last_exit_code": 0,
                    "run_count": 5
                }]
            })),
        )
        .await;
    assert!(s.is_success(), "{s} {v}");

    // Advance clock 2 hours so laptop-pro's health TTL and job schedule both expire while asleep.
    t.clock.advance(chrono::TimeDelta::seconds(7200));

    let overview = t.ok("GET", "/v1/health/overview", None, None).await;
    assert_eq!(overview["posture"], "healthy", "overview: {overview:?}");
    assert_eq!(overview["incidents"]["stale_hosts"], 0);
    assert_eq!(overview["incidents"]["asleep_hosts"], 1);
    assert_eq!(overview["incidents"]["overdue_jobs"], 0);
    assert_eq!(overview["incidents"]["version_skews"], 0);
    let host = overview["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["host"] == "laptop-pro")
        .unwrap();
    assert_eq!(host["sleepable"], true);
    assert_eq!(host["asleep"], true);

    let scheds = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(scheds["summary"]["overdue"], 0);
    let job = &scheds["jobs"][0];
    assert_eq!(job["state"], "ok");
    assert_eq!(job["host_stale"], true);
    assert_eq!(job["host_asleep"], true);

    // Clearing `sleepable` via admin PATCH while the host is offline immediately takes effect
    // even if a previous health snapshot reported `sleepable: true`.
    let (status, cleared) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/laptop-pro",
            Some(json!({ "sleepable": false })),
        )
        .await;
    assert!(status.is_success(), "{status} {cleared}");
    assert_eq!(cleared["sleepable"], false);
    let degraded = t.ok("GET", "/v1/health/overview", None, None).await;
    assert_eq!(degraded["posture"], "degraded");
    assert_eq!(degraded["incidents"]["stale_hosts"], 1);
    assert_eq!(degraded["incidents"]["asleep_hosts"], 0);
    assert_eq!(degraded["incidents"]["overdue_jobs"], 1);
}

#[tokio::test]
async fn launchd_reboot_never_run_preserves_prior_ok_and_active_runs_excludes_interactive_waiting()
{
    let t = T::new();
    let t0 = t.clock.now();

    // 1. Report a healthy launchd job with run_count=12.
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.hourly",
                "name": "com.example.hourly",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": t0,
                "next_run_at": t0 + chrono::TimeDelta::hours(1),
                "last_exit_code": 0,
                "run_count": 12
            }]
        })),
    )
    .await;

    // Simulate Mac reboot 2 hours later (past pre-boot next_run_at): collector reports
    // runs=0, state=never_run, no last_run_at. Server preserves ok + last_run_at and bounds a
    // fresh post-boot observation window so it is not immediately flagged overdue.
    t.clock.advance(chrono::TimeDelta::seconds(7200));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.hourly",
                "name": "com.example.hourly",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "never_run",
                "run_count": 0
            }]
        })),
    )
    .await;

    let scheds = t.ok("GET", "/v1/schedules", None, None).await;
    let job = &scheds["jobs"][0];
    assert_eq!(
        job["state"], "ok",
        "reboot must not regress ok -> never_run or false overdue: {job:?}"
    );
    assert_eq!(job["last_exit_code"], 0);
    assert!(job["last_run_at"].is_string());

    // A previously failing launchd job must STAY failing across a reboot (not flip to ok).
    let t_fail = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.hourly",
                "name": "com.example.hourly",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "failing",
                "last_run_at": t_fail,
                "last_exit_code": 1,
                "last_error": "boom",
                "run_count": 3
            }]
        })),
    )
    .await;
    t.clock.advance(chrono::TimeDelta::seconds(300));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.hourly",
                "name": "com.example.hourly",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "never_run",
                "run_count": 0
            }]
        })),
    )
    .await;
    let scheds_fail = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(scheds_fail["jobs"][0]["state"], "failing");
    assert_eq!(scheds_fail["jobs"][0]["last_exit_code"], 1);
    assert_eq!(scheds_fail["jobs"][0]["last_error"], "boom");

    // 2. Seed one running managed run + two parked interactive waiting_external runs.
    let now_ms = t.clock.now().timestamp_millis();
    t.exec(&format!(
        "INSERT INTO runs (id, origin, kind, state, runner, device, title, created_at, updated_at, cost_units) VALUES \
         ('run-managed-1', 'managed', 'worker', 'running', 't3', 'mac', 'w1', {now_ms}, {now_ms}, 2), \
         ('run-int-1', 'interactive', 'interactive', 'waiting_external', 't3', 'mac', 'chat1', {now_ms}, {now_ms}, 2), \
         ('run-int-2', 'interactive', 'interactive', 'waiting_external', 't3', 'mac', 'chat2', {now_ms}, {now_ms}, 2)"
    ));
    let overview = t.ok("GET", "/v1/health/overview", None, None).await;
    assert_eq!(overview["factory"]["active_runs"], 1);
}

#[tokio::test]
async fn schedules_suppresses_routine_ok_ticks_and_emits_on_meaningful_changes() {
    let t = T::new();
    let base = t.clock.now();

    let count_schedule_events = || async {
        t.event_types(0)
            .await
            .into_iter()
            .filter(|e| e == "schedules_updated")
            .count()
    };

    // 1. Initial report adds a systemd job and emits `schedules_updated`.
    let ack1 = t
        .ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "systemd",
                "jobs": [{
                    "id": "heartbeat.timer",
                    "name": "Heartbeat timer",
                    "category": "monitoring",
                    "enabled": true,
                    "schedule_human": "Every 1m",
                    "schedule_raw": "OnUnitActiveSec=60s",
                    "expected_interval_secs": 60,
                    "state": "ok",
                    "last_run_at": iso(base),
                    "next_run_at": iso(base + TimeDelta::minutes(1)),
                    "last_duration_ms": 120,
                    "last_exit_code": 0,
                    "run_count": 1
                }]
            })),
        )
        .await;
    assert_eq!(ack1["history_recorded"], 1);
    let mut expected_events = 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // 2. Routine ok -> ok tick advancing last_run_at, next_run_at, last_duration_ms, and run_count
    //    must update scheduled_jobs and scheduled_job_history quietly without emitting an event.
    t.advance(TimeDelta::minutes(1));
    let t1 = t.clock.now();
    let ack2 = t
        .ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "systemd",
                "jobs": [{
                    "id": "heartbeat.timer",
                    "name": "Heartbeat timer",
                    "category": "monitoring",
                    "enabled": true,
                    "schedule_human": "Every 1m",
                    "schedule_raw": "OnUnitActiveSec=60s",
                    "expected_interval_secs": 60,
                    "state": "ok",
                    "last_run_at": iso(t1),
                    "next_run_at": iso(t1 + TimeDelta::minutes(1)),
                    "last_duration_ms": 145,
                    "last_exit_code": 0,
                    "run_count": 2
                }]
            })),
        )
        .await;
    assert_eq!(ack2["history_recorded"], 1);
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "routine ok->ok tick must not emit schedules_updated"
    );

    let list = t
        .ok("GET", "/v1/schedules?source=systemd", None, None)
        .await;
    assert_eq!(list["jobs"][0]["last_run_at"], iso(t1));
    assert_eq!(
        list["jobs"][0]["next_run_at"],
        iso(t1 + TimeDelta::minutes(1))
    );
    assert_eq!(list["jobs"][0]["last_duration_ms"], 145);
    assert_eq!(list["jobs"][0]["run_count"], 2);

    let hist = t
        .ok(
            "GET",
            "/v1/schedules/mac:systemd:heartbeat.timer/history",
            None,
            None,
        )
        .await;
    assert_eq!(hist["entries"].as_array().unwrap().len(), 2);
    assert_eq!(hist["entries"][0]["run_count"], 2);

    // 3. Routine launchd silent ok -> ok tick (run_count increments with stale mtime)
    //    must also update scheduled_jobs and history quietly without emitting an event.
    let stale_mtime = t1 - TimeDelta::hours(2);
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.silent",
                "name": "Silent job",
                "category": "monitoring",
                "enabled": true,
                "schedule_human": "Every 5m",
                "schedule_raw": "StartInterval=300",
                "expected_interval_secs": 300,
                "state": "ok",
                "last_run_at": iso(stale_mtime),
                "next_run_at": iso(stale_mtime + TimeDelta::minutes(5)),
                "last_exit_code": 0,
                "run_count": 10
            }]
        })),
    )
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    t.advance(TimeDelta::minutes(5));
    let launchd_run_at = t.clock.now();
    let ack_launchd = t
        .ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "launchd",
                "jobs": [{
                    "id": "com.example.silent",
                    "name": "Silent job",
                    "category": "monitoring",
                    "enabled": true,
                    "schedule_human": "Every 5m",
                    "schedule_raw": "StartInterval=300",
                    "expected_interval_secs": 300,
                    "state": "ok",
                    "last_run_at": iso(stale_mtime),
                    "next_run_at": iso(stale_mtime + TimeDelta::minutes(5)),
                    "last_exit_code": 0,
                    "run_count": 11
                }]
            })),
        )
        .await;
    assert_eq!(ack_launchd["history_recorded"], 1);
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "routine launchd silent ok->ok tick must not emit schedules_updated"
    );
    let launchd_list = t
        .ok("GET", "/v1/schedules?source=launchd", None, None)
        .await;
    assert_eq!(launchd_list["jobs"][0]["last_run_at"], iso(launchd_run_at));
    assert_eq!(launchd_list["jobs"][0]["run_count"], 11);

    // Helper for pushing `heartbeat.timer` plus an optional second job.
    let push_systemd = |jobs: serde_json::Value| {
        let t = &t;
        async move {
            t.ok(
                "POST",
                "/v1/hosts/mac/schedules",
                None,
                Some(json!({ "source": "systemd", "jobs": jobs })),
            )
            .await
        }
    };

    // 4. Adding a second job (`never_run`) emits `schedules_updated`.
    push_systemd(json!([
        {
            "id": "heartbeat.timer",
            "name": "Heartbeat timer",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "OnUnitActiveSec=60s",
            "expected_interval_secs": 60,
            "state": "ok",
            "last_run_at": iso(t1),
            "next_run_at": iso(t1 + TimeDelta::minutes(1)),
            "last_exit_code": 0,
            "run_count": 2
        },
        {
            "id": "new.timer",
            "name": "New timer",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Hourly",
            "schedule_raw": "OnCalendar=hourly",
            "expected_interval_secs": 3600,
            "state": "never_run"
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // 5. State transition `never_run -> ok` emits `schedules_updated`.
    t.advance(TimeDelta::minutes(1));
    let t3 = t.clock.now();
    push_systemd(json!([
        {
            "id": "heartbeat.timer",
            "name": "Heartbeat timer",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "OnUnitActiveSec=60s",
            "expected_interval_secs": 60,
            "state": "ok",
            "last_run_at": iso(t3),
            "next_run_at": iso(t3 + TimeDelta::minutes(1)),
            "last_exit_code": 0,
            "run_count": 3
        },
        {
            "id": "new.timer",
            "name": "New timer",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Hourly",
            "schedule_raw": "OnCalendar=hourly",
            "expected_interval_secs": 3600,
            "state": "ok",
            "last_run_at": iso(t3),
            "next_run_at": iso(t3 + TimeDelta::hours(1)),
            "last_exit_code": 0,
            "run_count": 1
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // 6. Removing `new.timer` emits `schedules_updated`.
    let ack_prune = push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Every 1m",
        "schedule_raw": "OnUnitActiveSec=60s",
        "expected_interval_secs": 60,
        "state": "ok",
        "last_run_at": iso(t3),
        "next_run_at": iso(t3 + TimeDelta::minutes(1)),
        "last_exit_code": 0,
        "run_count": 3
    }]))
    .await;
    assert_eq!(ack_prune["pruned"], 1);
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // 7. State transition `ok -> failing` emits `schedules_updated`.
    t.advance(TimeDelta::minutes(1));
    let t4 = t.clock.now();
    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Every 1m",
        "schedule_raw": "OnUnitActiveSec=60s",
        "expected_interval_secs": 60,
        "state": "failing",
        "last_run_at": iso(t4),
        "next_run_at": iso(t4 + TimeDelta::minutes(1)),
        "last_exit_code": 1,
        "last_error": "timeout",
        "run_count": 4
    }]))
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // 8. Repeated `failing -> failing` tick with identical exit code & error stays quiet
    //    while updating scheduled_jobs and history.
    t.advance(TimeDelta::minutes(1));
    let t4b = t.clock.now();
    let ack_fail_repeat = push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Every 1m",
        "schedule_raw": "OnUnitActiveSec=60s",
        "expected_interval_secs": 60,
        "state": "failing",
        "last_run_at": iso(t4b),
        "next_run_at": iso(t4b + TimeDelta::minutes(1)),
        "last_exit_code": 1,
        "last_error": "timeout",
        "run_count": 5
    }]))
    .await;
    assert_eq!(ack_fail_repeat["history_recorded"], 1);
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "unchanged failing->failing tick must not emit schedules_updated"
    );

    // 9. Exit-code change while still `failing` emits `schedules_updated`.
    t.advance(TimeDelta::minutes(1));
    let t5 = t.clock.now();
    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Every 1m",
        "schedule_raw": "OnUnitActiveSec=60s",
        "expected_interval_secs": 60,
        "state": "failing",
        "last_run_at": iso(t5),
        "next_run_at": iso(t5 + TimeDelta::minutes(1)),
        "last_exit_code": 2,
        "last_error": "timeout",
        "run_count": 6
    }]))
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // 10. `last_error` change while still `failing` emits `schedules_updated`.
    t.advance(TimeDelta::minutes(1));
    let t6 = t.clock.now();
    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Every 1m",
        "schedule_raw": "OnUnitActiveSec=60s",
        "expected_interval_secs": 60,
        "state": "failing",
        "last_run_at": iso(t6),
        "next_run_at": iso(t6 + TimeDelta::minutes(1)),
        "last_exit_code": 2,
        "last_error": "connection refused",
        "run_count": 7
    }]))
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // 11. Recovery `failing -> ok` emits `schedules_updated`.
    t.advance(TimeDelta::minutes(1));
    let t7 = t.clock.now();
    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Every 1m",
        "schedule_raw": "OnUnitActiveSec=60s",
        "expected_interval_secs": 60,
        "state": "ok",
        "last_run_at": iso(t7),
        "next_run_at": iso(t7 + TimeDelta::minutes(1)),
        "last_exit_code": 0,
        "run_count": 8
    }]))
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // 12. Schedule edits (`schedule_raw`, `schedule_human`) emit `schedules_updated` even when
    //     timestamps and state are unchanged, while `expected_interval_secs` jitter alone stays
    //     quiet because systemd derives it from `next_run_at - last_run_at`.
    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Every 1m",
        "schedule_raw": "OnCalendar=minutely",
        "expected_interval_secs": 60,
        "state": "ok",
        "last_run_at": iso(t7),
        "next_run_at": iso(t7 + TimeDelta::minutes(1)),
        "last_exit_code": 0,
        "run_count": 8
    }]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "schedule_raw change must emit schedules_updated"
    );

    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Minutely",
        "schedule_raw": "OnCalendar=minutely",
        "expected_interval_secs": 60,
        "state": "ok",
        "last_run_at": iso(t7),
        "next_run_at": iso(t7 + TimeDelta::minutes(1)),
        "last_exit_code": 0,
        "run_count": 8
    }]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "schedule_human change must emit schedules_updated"
    );

    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Minutely",
        "schedule_raw": "OnCalendar=minutely",
        "expected_interval_secs": 120,
        "state": "ok",
        "last_run_at": iso(t7),
        "next_run_at": iso(t7 + TimeDelta::minutes(1)),
        "last_exit_code": 0,
        "run_count": 8
    }]))
    .await;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "expected_interval_secs change alone must not emit schedules_updated"
    );

    // 13. `enabled` toggle emits `schedules_updated` even if state were unchanged.
    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": false,
        "schedule_human": "Minutely",
        "schedule_raw": "OnCalendar=minutely",
        "expected_interval_secs": 120,
        "state": "ok",
        "last_run_at": iso(t7),
        "next_run_at": iso(t7 + TimeDelta::minutes(1)),
        "last_exit_code": 0,
        "run_count": 8
    }]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "enabled toggle must emit schedules_updated"
    );

    // 14. Overdue recovery (`overdue -> ok`) emits `schedules_updated` even though stored state
    //     stays `"ok"`, while a stalled `overdue -> overdue` poll stays quiet.
    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Minutely",
        "schedule_raw": "OnCalendar=minutely",
        "expected_interval_secs": 120,
        "state": "ok",
        "last_run_at": iso(t7),
        "next_run_at": iso(t7 + TimeDelta::minutes(2)),
        "last_exit_code": 0,
        "run_count": 8
    }]))
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // Advance past next_run_at + 120s grace so the job is dynamically overdue.
    t.advance(TimeDelta::minutes(5));
    let overdue_view = t
        .ok("GET", "/v1/schedules?source=systemd", None, None)
        .await;
    assert_eq!(overdue_view["jobs"][0]["state"], "overdue");

    // Repeated stalled poll while already overdue emits no extra event.
    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Minutely",
        "schedule_raw": "OnCalendar=minutely",
        "expected_interval_secs": 120,
        "state": "ok",
        "last_run_at": iso(t7),
        "next_run_at": iso(t7 + TimeDelta::minutes(2)),
        "last_exit_code": 0,
        "run_count": 8
    }]))
    .await;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "repeated stalled overdue->overdue poll must not emit schedules_updated"
    );

    // Job fires and recovers from overdue -> ok: must emit `schedules_updated`.
    let t_recover = t.clock.now();
    push_systemd(json!([{
        "id": "heartbeat.timer",
        "name": "Heartbeat timer",
        "category": "monitoring",
        "enabled": true,
        "schedule_human": "Minutely",
        "schedule_raw": "OnCalendar=minutely",
        "expected_interval_secs": 120,
        "state": "ok",
        "last_run_at": iso(t_recover),
        "next_run_at": iso(t_recover + TimeDelta::minutes(2)),
        "last_exit_code": 0,
        "run_count": 9
    }]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "overdue->ok recovery must emit schedules_updated"
    );
}

#[tokio::test]
async fn schedules_suppresses_running_flips_next_elapse_and_interval_jitter() {
    let t = T::new();
    let base = t.clock.now();

    let count_schedule_events = || async {
        t.event_types(0)
            .await
            .into_iter()
            .filter(|e| e == "schedules_updated")
            .count()
    };

    let push_systemd = |jobs: serde_json::Value| {
        let t = &t;
        async move {
            t.ok(
                "POST",
                "/v1/hosts/mac/schedules",
                None,
                Some(json!({ "source": "systemd", "jobs": jobs })),
            )
            .await
        }
    };

    // 1. Seed a 1m heartbeat timer (`ok`) + a 15m calendar timer with systemd `; next_elapse=...`.
    push_systemd(json!([
        {
            "id": "vps-heartbeat.timer",
            "name": "VPS heartbeat",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnUnitActiveSec=60s ; next_elapse=59s }",
            "expected_interval_secs": 60,
            "state": "ok",
            "last_run_at": iso(base),
            "next_run_at": iso(base + TimeDelta::seconds(60)),
            "last_exit_code": 0
        },
        {
            "id": "vps-vault-health.timer",
            "name": "Vault health",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "*-*-* *:00/15:00",
            "schedule_raw": "{ OnCalendar=*-*-* *:00/15:00 ; next_elapse=Sat 2026-11-28 13:15:00 CST }",
            "expected_interval_secs": 900,
            "state": "ok",
            "last_run_at": iso(base),
            "next_run_at": iso(base + TimeDelta::seconds(900)),
            "last_exit_code": 0
        }
    ]))
    .await;
    let mut expected_events = 1;
    assert_eq!(count_schedule_events().await, expected_events);

    // 2. Routine `ok -> running` mid-execution with `expected_interval_secs` dropping to None,
    //    `next_run_at` absent, `last_exit_code` None (launchd) or 0 (systemd), and `next_elapse=`
    //    changing + `expected_interval_secs` jittering (900 -> 875) on the calendar timer:
    //    must stay quiet while updating scheduled_jobs and recording history.
    t.advance(TimeDelta::seconds(60));
    let t1 = t.clock.now();
    let ack_run = push_systemd(json!([
        {
            "id": "vps-heartbeat.timer",
            "name": "VPS heartbeat",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnUnitActiveSec=60s ; next_elapse=n/a }",
            "state": "running",
            "last_run_at": iso(t1)
        },
        {
            "id": "vps-vault-health.timer",
            "name": "Vault health",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "*-*-* *:00/15:00",
            "schedule_raw": "{ OnCalendar=*-*-* *:00/15:00 ; next_elapse=Sat 2026-11-28 13:30:00 CST }",
            "expected_interval_secs": 875,
            "state": "ok",
            "last_run_at": iso(t1),
            "next_run_at": iso(t1 + TimeDelta::seconds(875)),
            "last_exit_code": 0
        }
    ]))
    .await;
    assert_eq!(ack_run["history_recorded"], 2);
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "routine ok->running, next_elapse= change, and interval jitter must not emit schedules_updated"
    );

    // 3. Routine `running -> ok` with `expected_interval_secs` returning `None -> Some(60)`,
    //    `last_exit_code` returning `None -> Some(0)`, and calendar interval jittering `875 -> 900`:
    //    must stay quiet while updating scheduled_jobs.
    t.advance(TimeDelta::seconds(60));
    let t2 = t.clock.now();
    push_systemd(json!([
        {
            "id": "vps-heartbeat.timer",
            "name": "VPS heartbeat",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnUnitActiveSec=60s ; next_elapse=58s }",
            "expected_interval_secs": 60,
            "state": "ok",
            "last_run_at": iso(t2),
            "next_run_at": iso(t2 + TimeDelta::seconds(60)),
            "last_exit_code": 0
        },
        {
            "id": "vps-vault-health.timer",
            "name": "Vault health",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "*-*-* *:00/15:00",
            "schedule_raw": "{ OnCalendar=*-*-* *:00/15:00 ; next_elapse=Sat 2026-11-28 13:45:00 CST }",
            "expected_interval_secs": 900,
            "state": "ok",
            "last_run_at": iso(t2),
            "next_run_at": iso(t2 + TimeDelta::seconds(900)),
            "last_exit_code": 0
        }
    ]))
    .await;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "routine running->ok must not emit schedules_updated"
    );

    let list = t
        .ok("GET", "/v1/schedules?source=systemd", None, None)
        .await;
    let hb = list["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|j| j["id"] == "vps-heartbeat.timer")
        .unwrap();
    assert_eq!(hb["state"], "ok");
    assert_eq!(hb["last_run_at"], iso(t2));
    assert_eq!(hb["expected_interval_secs"], 60);

    // 4. Real schedule edit inside `{ OnCalendar=... ; next_elapse=... }` MUST emit.
    push_systemd(json!([
        {
            "id": "vps-heartbeat.timer",
            "name": "VPS heartbeat",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnUnitActiveSec=60s ; next_elapse=58s }",
            "expected_interval_secs": 60,
            "state": "ok",
            "last_run_at": iso(t2),
            "next_run_at": iso(t2 + TimeDelta::seconds(60)),
            "last_exit_code": 0
        },
        {
            "id": "vps-vault-health.timer",
            "name": "Vault health",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "*-*-* *:00/15:00",
            "schedule_raw": "{ OnCalendar=*-*-* *:00/30:00 ; next_elapse=Sat 2026-11-28 14:00:00 CST }",
            "expected_interval_secs": 1800,
            "state": "ok",
            "last_run_at": iso(t2),
            "next_run_at": iso(t2 + TimeDelta::seconds(1800)),
            "last_exit_code": 0
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "real OnCalendar edit must emit schedules_updated even when next_elapse= is present"
    );

    // 5. Transitions involving `running` and non-`ok` states MUST still emit:
    //    `overdue -> running`, `running -> failing`, and `failing -> running`.
    t.advance(TimeDelta::minutes(5));
    let t_late = t.clock.now();
    let overdue_list = t
        .ok(
            "GET",
            "/v1/schedules?source=systemd&status=overdue",
            None,
            None,
        )
        .await;
    assert_eq!(overdue_list["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(overdue_list["jobs"][0]["id"], "vps-heartbeat.timer");

    // `overdue -> running` must emit.
    push_systemd(json!([
        {
            "id": "vps-heartbeat.timer",
            "name": "VPS heartbeat",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnUnitActiveSec=60s ; next_elapse=n/a }",
            "state": "running",
            "last_run_at": iso(t_late),
            "last_exit_code": 0
        },
        {
            "id": "vps-vault-health.timer",
            "name": "Vault health",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "*-*-* *:00/15:00",
            "schedule_raw": "{ OnCalendar=*-*-* *:00/30:00 ; next_elapse=Sat 2026-11-28 14:00:00 CST }",
            "expected_interval_secs": 1800,
            "state": "ok",
            "last_run_at": iso(t2),
            "next_run_at": iso(t2 + TimeDelta::seconds(1800)),
            "last_exit_code": 0
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "overdue->running transition must emit schedules_updated"
    );

    // `running -> failing` must emit.
    t.advance(TimeDelta::seconds(15));
    let t_fail = t.clock.now();
    push_systemd(json!([
        {
            "id": "vps-heartbeat.timer",
            "name": "VPS heartbeat",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnUnitActiveSec=60s ; next_elapse=45s }",
            "expected_interval_secs": 60,
            "state": "failing",
            "last_run_at": iso(t_fail),
            "next_run_at": iso(t_fail + TimeDelta::seconds(60)),
            "last_exit_code": 1,
            "last_error": "systemd result=exit-code"
        },
        {
            "id": "vps-vault-health.timer",
            "name": "Vault health",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "*-*-* *:00/15:00",
            "schedule_raw": "{ OnCalendar=*-*-* *:00/30:00 ; next_elapse=Sat 2026-11-28 14:00:00 CST }",
            "expected_interval_secs": 1800,
            "state": "ok",
            "last_run_at": iso(t2),
            "next_run_at": iso(t2 + TimeDelta::seconds(1800)),
            "last_exit_code": 0
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "running->failing transition must emit schedules_updated"
    );

    // `failing -> running` must emit.
    t.advance(TimeDelta::seconds(60));
    let t_retry = t.clock.now();
    push_systemd(json!([
        {
            "id": "vps-heartbeat.timer",
            "name": "VPS heartbeat",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnUnitActiveSec=60s ; next_elapse=n/a }",
            "state": "running",
            "last_run_at": iso(t_retry),
            "last_exit_code": 0
        },
        {
            "id": "vps-vault-health.timer",
            "name": "Vault health",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "*-*-* *:00/15:00",
            "schedule_raw": "{ OnCalendar=*-*-* *:00/30:00 ; next_elapse=Sat 2026-11-28 14:00:00 CST }",
            "expected_interval_secs": 1800,
            "state": "ok",
            "last_run_at": iso(t2),
            "next_run_at": iso(t2 + TimeDelta::seconds(1800)),
            "last_exit_code": 0
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "failing->running transition must emit schedules_updated"
    );

    // `failing -> running -> ok` recovery completion must also emit `schedules_updated`.
    t.advance(TimeDelta::seconds(15));
    let t_retry_ok = t.clock.now();
    push_systemd(json!([
        {
            "id": "vps-heartbeat.timer",
            "name": "VPS heartbeat",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnUnitActiveSec=60s ; next_elapse=45s }",
            "expected_interval_secs": 60,
            "state": "ok",
            "last_run_at": iso(t_retry_ok),
            "next_run_at": iso(t_retry_ok + TimeDelta::seconds(60)),
            "last_exit_code": 0
        },
        {
            "id": "vps-vault-health.timer",
            "name": "Vault health",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "*-*-* *:00/15:00",
            "schedule_raw": "{ OnCalendar=*-*-* *:00/30:00 ; next_elapse=Sat 2026-11-28 14:00:00 CST }",
            "expected_interval_secs": 1800,
            "state": "ok",
            "last_run_at": iso(t2),
            "next_run_at": iso(t2 + TimeDelta::seconds(1800)),
            "last_exit_code": 0
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "failing->running->ok recovery must emit schedules_updated"
    );

    // 6. `never_run -> running -> ok` emits on both transitions, and subsequent routine
    //    `ok -> running -> ok` cycles with multi-block `{ ... ; next_elapse=... }` calendar
    //    specs stay quiet when only `next_elapse=` and `expected_interval_secs` change.
    push_systemd(json!([
        {
            "id": "multi-cal.timer",
            "name": "Multi calendar",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Mon,Fri 09:00",
            "schedule_raw": "{ OnCalendar=Mon 09:00 ; next_elapse=Mon 2026-11-30 09:00:00 UTC } { OnCalendar=Fri 09:00 ; next_elapse=Fri 2026-12-04 09:00:00 UTC }",
            "expected_interval_secs": 259200,
            "state": "never_run"
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    push_systemd(json!([
        {
            "id": "multi-cal.timer",
            "name": "Multi calendar",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Mon,Fri 09:00",
            "schedule_raw": "{ OnCalendar=Mon 09:00 ; next_elapse=Mon 2026-12-07 09:00:00 UTC } { OnCalendar=Fri 09:00 ; next_elapse=Fri 2026-12-04 09:00:00 UTC }",
            "expected_interval_secs": 345600,
            "state": "running",
            "last_run_at": iso(t_retry_ok)
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "never_run->running must emit schedules_updated"
    );

    push_systemd(json!([
        {
            "id": "multi-cal.timer",
            "name": "Multi calendar",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Mon,Fri 09:00",
            "schedule_raw": "{ OnCalendar=Mon 09:00 ; next_elapse=Mon 2026-12-07 09:00:00 UTC } { OnCalendar=Fri 09:00 ; next_elapse=Fri 2026-12-11 09:00:00 UTC }",
            "expected_interval_secs": 259200,
            "state": "ok",
            "last_run_at": iso(t_retry_ok + TimeDelta::seconds(30)),
            "next_run_at": iso(t_retry_ok + TimeDelta::days(3)),
            "last_exit_code": 0
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "never_run->running->ok initial completion must emit schedules_updated"
    );

    // Subsequent routine `ok -> running -> ok` with multi-block `next_elapse=` changes stays quiet.
    t.advance(TimeDelta::minutes(1));
    let t_multi2 = t.clock.now();
    push_systemd(json!([
        {
            "id": "multi-cal.timer",
            "name": "Multi calendar",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Mon,Fri 09:00",
            "schedule_raw": "{ OnCalendar=Mon 09:00 ; next_elapse=Mon 2026-12-14 09:00:00 UTC } { OnCalendar=Fri 09:00 ; next_elapse=Fri 2026-12-11 09:00:00 UTC }",
            "state": "running",
            "last_run_at": iso(t_multi2)
        }
    ]))
    .await;
    push_systemd(json!([
        {
            "id": "multi-cal.timer",
            "name": "Multi calendar",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Mon,Fri 09:00",
            "schedule_raw": "{ OnCalendar=Mon 09:00 ; next_elapse=Mon 2026-12-14 09:00:00 UTC } { OnCalendar=Fri 09:00 ; next_elapse=Fri 2026-12-18 09:00:00 UTC }",
            "expected_interval_secs": 345600,
            "state": "ok",
            "last_run_at": iso(t_multi2 + TimeDelta::seconds(10)),
            "next_run_at": iso(t_multi2 + TimeDelta::days(4)),
            "last_exit_code": 0
        }
    ]))
    .await;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "subsequent multi-block ok->running->ok with next_elapse= changes must stay quiet"
    );

    // 7. Defensive server guard for older systemd CLI reporters: if normalized `schedule_raw`
    //    is unchanged and `schedule_human` flaps between `"Every 1m"` and `"Systemd timer"`
    //    when `next_run_at` transiently drops to `None`, stay quiet.
    let t_flap = t.clock.now();
    push_systemd(json!([
        {
            "id": "watchdog.timer",
            "name": "Watchdog",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnBootUSec=3min ; next_elapse=3min }",
            "expected_interval_secs": 60,
            "state": "ok",
            "last_run_at": iso(t_flap),
            "next_run_at": iso(t_flap + TimeDelta::seconds(60)),
            "last_exit_code": 0
        }
    ]))
    .await;
    expected_events += 1;
    assert_eq!(count_schedule_events().await, expected_events);

    t.advance(TimeDelta::seconds(60));
    let t_flap2 = t.clock.now();
    push_systemd(json!([
        {
            "id": "watchdog.timer",
            "name": "Watchdog",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Systemd timer",
            "schedule_raw": "{ OnBootUSec=3min ; next_elapse=3min }",
            "state": "ok",
            "last_run_at": iso(t_flap2),
            "last_exit_code": 0
        }
    ]))
    .await;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "transient fallback to \"Systemd timer\" with unchanged schedule_raw must stay quiet"
    );
    // And the stored schedule_human must NOT regress to "Systemd timer".
    let wd_mid = t
        .ok("GET", "/v1/schedules?source=systemd", None, None)
        .await;
    assert_eq!(wd_mid["jobs"][0]["schedule_human"], "Every 1m");

    t.advance(TimeDelta::seconds(60));
    let t_flap3 = t.clock.now();
    push_systemd(json!([
        {
            "id": "watchdog.timer",
            "name": "Watchdog",
            "category": "monitoring",
            "enabled": true,
            "schedule_human": "Every 1m",
            "schedule_raw": "{ OnBootUSec=3min ; next_elapse=3min }",
            "expected_interval_secs": 60,
            "state": "ok",
            "last_run_at": iso(t_flap3),
            "next_run_at": iso(t_flap3 + TimeDelta::seconds(60)),
            "last_exit_code": 0
        }
    ]))
    .await;
    assert_eq!(
        count_schedule_events().await,
        expected_events,
        "return from \"Systemd timer\" fallback with unchanged schedule_raw must stay quiet"
    );
}

#[tokio::test]
async fn health_feedback_disabled_by_default_never_files_for_failures_overdue_or_alerts() {
    let t = T::new();
    let t0 = t.clock.now();

    // Fresh host health with a non-Watchdog firing alert.
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({
            "collector": "prometheus",
            "ttl_secs": 3600,
            "alerts": [
                { "name": "HighCPU", "severity": "critical", "state": "firing", "host": "board-host", "summary": "CPU pegged" }
            ]
        })),
    )
    .await;

    // 3 consecutive failures of a non-OS job + an already-overdue non-OS job.
    for run in 1..=3 {
        t.advance(TimeDelta::minutes(10));
        let now = t.clock.now();
        t.ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "backup.job",
                        "name": "Backup job",
                        "category": "backup",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "StartInterval=3600",
                        "expected_interval_secs": 3600,
                        "state": "failing",
                        "last_run_at": iso(now),
                        "last_exit_code": 1,
                        "run_count": run,
                        "last_error": "backup timed out"
                    },
                    {
                        "id": "hourly-sync",
                        "name": "Hourly sync",
                        "category": "sync",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "StartInterval=3600",
                        "expected_interval_secs": 3600,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::hours(3)),
                        "next_run_at": iso(t0 - TimeDelta::hours(2)),
                        "last_exit_code": 0,
                        "run_count": 5
                    }
                ]
            })),
        )
        .await;
    }

    let sweep = t.sweep_health_feedback();
    assert!(sweep.filed.is_empty() && sweep.updated.is_empty());
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);
}

#[tokio::test]
async fn schedule_feedback_failure_threshold_dedup_redaction_running_and_recovery() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
    });

    // Helper to list feedback items on `board-feedback`.
    let feedback_tasks = || async {
        t.ok("GET", "/v1/tasks?board=board-feedback", None, None)
            .await
            .as_array()
            .cloned()
            .unwrap()
    };

    // Failure #1: below threshold (default 2) -> must NOT file feedback.
    let t1 = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "failing",
                    "last_run_at": iso(t1),
                    "last_exit_code": 1,
                    "run_count": 1,
                    "last_error": "first transient failure"
                }
            ]
        })),
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Repeat unchanged scrape of Failure #1 (same last_run_at + run_count) must NOT count as a 2nd failure.
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "failing",
                    "last_run_at": iso(t1),
                    "last_exit_code": 1,
                    "run_count": 1,
                    "last_error": "first transient failure"
                }
            ]
        })),
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Intermediate `running` transition preserves the streak (does not reset).
    t.advance(TimeDelta::minutes(55));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "running",
                    "last_run_at": iso(t1),
                    "last_exit_code": 1,
                    "run_count": 1
                }
            ]
        })),
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Failure #2 with secrets in `last_error`: hits threshold 2 -> files single redacted item.
    t.advance(TimeDelta::minutes(2));
    let t2 = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "failing",
                    "last_run_at": iso(t2),
                    "last_exit_code": 124,
                    "run_count": 2,
                    "last_error": concat!(
                        "upload failed: https://admin:supersecret@db.internal/b Authorization: Bearer ",
                        "ghp_",
                        "1234567890abcdef"
                    )
                }
            ]
        })),
    )
    .await;
    let items = feedback_tasks().await;
    assert_eq!(items.len(), 1);
    let item = &items[0];
    let first_id = item["id"].as_str().unwrap().to_owned();
    assert_eq!(
        item["feedback"]["signature"],
        "schedule:mac:launchd:backup.job"
    );
    assert_eq!(item["feedback"]["about"], "schedules");
    assert_eq!(item["feedback"]["source"], "signal");
    assert_eq!(item["feedback"]["reports"], 1);
    let body = item["body"].as_str().unwrap();
    assert!(body.contains("Host: mac"), "{body}");
    assert!(body.contains("Source: launchd"), "{body}");
    assert!(body.contains("Exit code: 124"), "{body}");
    assert!(body.contains("<redacted>"), "{body}");
    assert!(!body.contains("supersecret"), "secret leaked: {body}");
    assert!(
        !body.contains(concat!("ghp_", "1234567890abcdef")),
        "token leaked: {body}"
    );

    // Repeat unchanged scrape of Failure #2 must NOT inflate reports.
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "failing",
                    "last_run_at": iso(t2),
                    "last_exit_code": 124,
                    "run_count": 2,
                    "last_error": "upload failed: timeout"
                }
            ]
        })),
    )
    .await;
    assert_eq!(feedback_tasks().await.len(), 1);
    assert_eq!(feedback_tasks().await[0]["feedback"]["reports"], 1);

    // Failure #3 (new failed run): deduplicates against open feedback item and increments reports.
    t.advance(TimeDelta::minutes(55));
    let t3 = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "failing",
                    "last_run_at": iso(t3),
                    "last_exit_code": 124,
                    "run_count": 3,
                    "last_error": "timed out again"
                }
            ]
        })),
    )
    .await;
    assert_eq!(feedback_tasks().await.len(), 1);
    assert_eq!(feedback_tasks().await[0]["feedback"]["reports"], 2);

    // Same job name failing 2x on a DIFFERENT host (`pro`) must file its own separate feedback item
    // rather than fuzzy-merging across hosts.
    for run in 1..=2 {
        t.advance(TimeDelta::minutes(10));
        let now = t.clock.now();
        let (st, v) = t
            .as_user(
                "POST",
                "/v1/hosts/pro/schedules",
                Some(json!({
                    "source": "launchd",
                    "jobs": [
                        {
                            "id": "backup.job",
                            "name": "Backup job",
                            "category": "backup",
                            "enabled": true,
                            "schedule_human": "Hourly",
                            "schedule_raw": "StartInterval=3600",
                            "expected_interval_secs": 3600,
                            "state": "failing",
                            "last_run_at": iso(now),
                            "last_exit_code": 124,
                            "run_count": run,
                            "last_error": "timed out on pro"
                        }
                    ]
                })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
    }
    let items = feedback_tasks().await;
    assert_eq!(items.len(), 2);
    assert!(
        items
            .iter()
            .any(|i| i["feedback"]["signature"] == "schedule:pro:launchd:backup.job")
    );

    // Recovery (`ok`) resets consecutive failure streak for `mac`.
    t.advance(TimeDelta::minutes(10));
    let t_ok = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t_ok),
                    "next_run_at": iso(t_ok + TimeDelta::hours(1)),
                    "last_exit_code": 0,
                    "run_count": 4
                }
            ]
        })),
    )
    .await;

    // 1 failure after `ok` must NOT trigger (streak reset to 1 < 2).
    t.advance(TimeDelta::hours(1));
    let t4 = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "failing",
                    "last_run_at": iso(t4),
                    "last_exit_code": 1,
                    "run_count": 5,
                    "last_error": "post-recovery fail 1"
                }
            ]
        })),
    )
    .await;
    assert_eq!(t.get_task(&first_id).await["feedback"]["reports"], 2);

    // 2nd consecutive failure after `ok` increments reports on the still-open feedback item.
    t.advance(TimeDelta::hours(1));
    let t5 = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "failing",
                    "last_run_at": iso(t5),
                    "last_exit_code": 1,
                    "run_count": 6,
                    "last_error": "post-recovery fail 2"
                }
            ]
        })),
    )
    .await;
    assert_eq!(t.get_task(&first_id).await["feedback"]["reports"], 3);
    assert_eq!(feedback_tasks().await.len(), 2);

    // Resolving the feedback item (`fixed`) + recovery (`ok`) + 2 new failures files a fresh
    // recurring feedback item (`recurs == first_id`).
    t.register("t3:triage", Some(REPO), None).await;
    let (st, v) = t
        .call(
            "POST",
            &format!("/v1/feedback/{first_id}/resolve"),
            Some("t3:triage"),
            Some(json!({
                "agent": "t3:triage",
                "kind": "fixed",
                "reason": "increased backup timeout"
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    t.advance(TimeDelta::hours(1));
    let t_ok2 = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "backup.job",
                    "name": "Backup job",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t_ok2),
                    "next_run_at": iso(t_ok2 + TimeDelta::hours(1)),
                    "last_exit_code": 0,
                    "run_count": 7
                }
            ]
        })),
    )
    .await;

    for run in 8..=9 {
        t.advance(TimeDelta::hours(1));
        let now = t.clock.now();
        t.ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "backup.job",
                        "name": "Backup job",
                        "category": "backup",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "StartInterval=3600",
                        "expected_interval_secs": 3600,
                        "state": "failing",
                        "last_run_at": iso(now),
                        "last_exit_code": 124,
                        "run_count": run,
                        "last_error": "recurred timeout"
                    }
                ]
            })),
        )
        .await;
    }
    let items_after_recur = feedback_tasks().await;
    assert_eq!(items_after_recur.len(), 3);
    let recurred = items_after_recur
        .iter()
        .find(|i| i["feedback"]["recurs"] == first_id)
        .expect("expected recurring feedback item");
    assert_eq!(
        recurred["feedback"]["signature"],
        "schedule:mac:launchd:backup.job"
    );
    assert_eq!(recurred["feedback"]["reports"], 1);
}

#[tokio::test]
async fn schedule_feedback_excludes_os_category_and_handles_overdue_online_vs_asleep() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
    });

    // Register a sleepable laptop (`air`) alongside always-on `mac`.
    let (st, v) = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": "air" })))
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/air",
            Some(json!({ "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let t0 = t.clock.now();
    // Both hosts start online/reporting.
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/air/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // OS-category job fails 3x on `mac` -> excluded from feedback.
    for run in 1..=3 {
        let at = t0 + TimeDelta::minutes(run);
        t.ok(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "systemd",
                "jobs": [
                    {
                        "id": "apt-daily.timer",
                        "name": "APT daily",
                        "category": "os",
                        "enabled": true,
                        "schedule_human": "Daily",
                        "schedule_raw": "OnCalendar=daily",
                        "expected_interval_secs": 86400,
                        "state": "failing",
                        "last_run_at": iso(at),
                        "last_exit_code": 1,
                        "run_count": run,
                        "last_error": "os timer failed"
                    },
                    {
                        "id": "online-sync.timer",
                        "name": "Online sync",
                        "category": "sync",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "OnCalendar=hourly",
                        "expected_interval_secs": 3600,
                        "state": "ok",
                        "last_run_at": iso(t0),
                        "next_run_at": iso(t0 + TimeDelta::hours(1)),
                        "last_exit_code": 0,
                        "run_count": 10
                    }
                ]
            })),
        )
        .await;
    }

    // Sleepable `air` has an hourly non-OS job.
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/air/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "air.backup",
                        "name": "Air backup",
                        "category": "backup",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "StartInterval=3600",
                        "expected_interval_secs": 3600,
                        "state": "ok",
                        "last_run_at": iso(t0),
                        "next_run_at": iso(t0 + TimeDelta::hours(1)),
                        "last_exit_code": 0,
                        "run_count": 5
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Advance 90m (past next_run_at + 15m grace).
    // Report `mac`'s still-stalled schedule snapshot while health TTL is transiently expired
    // (so `upsert_host_schedules` records the post-overdue `reported_at` without filing yet),
    // then refresh ONLY `mac` health so `mac` is online/reporting while `air` is asleep.
    t.advance(TimeDelta::minutes(90));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "systemd",
            "jobs": [
                {
                    "id": "apt-daily.timer",
                    "name": "APT daily",
                    "category": "os",
                    "enabled": true,
                    "schedule_human": "Daily",
                    "schedule_raw": "OnCalendar=daily",
                    "expected_interval_secs": 86400,
                    "state": "failing",
                    "last_run_at": iso(t0 + TimeDelta::minutes(3)),
                    "last_exit_code": 1,
                    "run_count": 3,
                    "last_error": "os timer failed"
                },
                {
                    "id": "online-sync.timer",
                    "name": "Online sync",
                    "category": "sync",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "OnCalendar=hourly",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(t0 + TimeDelta::hours(1)),
                    "last_exit_code": 0,
                    "run_count": 10
                }
            ]
        })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;

    let s1 = t.sweep_health_feedback();
    assert_eq!(s1.filed.len(), 1, "{s1:?}");
    let overdue_id = s1.filed[0].to_string();
    let overdue_task = t.get_task(&overdue_id).await;
    assert_eq!(
        overdue_task["feedback"]["signature"],
        "schedule:mac:systemd:online-sync.timer"
    );
    assert_eq!(overdue_task["feedback"]["reports"], 1);
    // Neither `apt-daily.timer` (category=os) nor `air.backup` (host asleep) filed!
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 1);

    // Immediate repeat sweep within 1h cooldown skips without spamming.
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    let s2 = t.sweep_health_feedback();
    assert!(s2.filed.is_empty() && s2.updated.is_empty());
    assert_eq!(s2.skipped_cooldown, 1);
    assert_eq!(t.get_task(&overdue_id).await["feedback"]["reports"], 1);

    // After 1h cooldown while still overdue and online, increments reports on the same open item.
    t.advance(TimeDelta::minutes(60));
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    let s3 = t.sweep_health_feedback();
    assert!(s3.filed.is_empty());
    assert_eq!(s3.updated.len(), 1);
    assert_eq!(t.get_task(&overdue_id).await["feedback"]["reports"], 2);
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 1);
}

#[tokio::test]
async fn external_alert_feedback_persistence_watchdog_pending_dedup_and_recovery() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.alert_firing_after_secs = 600; // 10 minutes
    });

    let push_alerts = |alerts: serde_json::Value, ttl_secs: u64| {
        let t = &t;
        async move {
            let (st, v) = t
                .as_user(
                    "POST",
                    "/v1/hosts/mac/health",
                    Some(json!({
                        "collector": "prometheus",
                        "ttl_secs": ttl_secs,
                        "alerts": alerts
                    })),
                )
                .await;
            assert!(st.is_success(), "{st} {v}");
        }
    };

    // t = 0: Watchdog (both flag and name), pending alert, HighMemory (firing), FlappyAlert (firing).
    push_alerts(
        json!([
            { "name": "Watchdog", "severity": "info", "state": "firing", "is_watchdog": true, "summary": "alive", "source": "alertmanager" },
            { "name": "watchdog", "severity": "warning", "state": "firing", "is_watchdog": false, "summary": "name-only watchdog", "source": "alertmanager" },
            { "name": "PendingDisk", "severity": "warning", "state": "pending", "host": "board-host", "summary": "disk rising", "source": "alertmanager" },
            { "name": "HighMemory", "severity": "critical", "state": "firing", "host": "board-host", "summary": "RAM > 95% on board-host", "source": "alertmanager" },
            { "name": "FlappyAlert", "severity": "warning", "state": "firing", "host": "board-host", "summary": "brief spike", "source": "alertmanager" }
        ]),
        300,
    )
    .await;

    // Overview ignores pending alerts and Watchdogs in `firing_alerts`.
    let overview = t.ok("GET", "/v1/health/overview", None, None).await;
    assert_eq!(overview["incidents"]["firing_alerts"], 2);
    assert_eq!(overview["incidents"]["watchdog_ok"], true);
    // Nothing filed yet at t = 0.
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // t = 5m: `host` collector with empty alerts must NOT reset `prometheus` alert tracking;
    // `FlappyAlert` flips to `pending`, resetting its firing window; `HighMemory` stays firing (5m < 10m).
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    push_alerts(
        json!([
            { "name": "Watchdog", "severity": "info", "is_watchdog": true, "summary": "alive" },
            { "name": "PendingDisk", "severity": "warning", "state": "pending", "host": "board-host", "summary": "disk rising" },
            { "name": "HighMemory", "severity": "critical", "state": "firing", "host": "board-host", "summary": "RAM > 95% on board-host", "source": "alertmanager" },
            { "name": "FlappyAlert", "severity": "warning", "state": "pending", "host": "board-host", "summary": "brief spike" }
        ]),
        300,
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // t = 10m: `HighMemory` hits 600s continuous firing -> files `alert:HighMemory:board-host`!
    // `FlappyAlert` and `PendingDisk` start firing at t = 10m -> must NOT file yet.
    // `Watchdog` is always excluded.
    t.advance(TimeDelta::minutes(5));
    push_alerts(
        json!([
            { "name": "Watchdog", "severity": "info", "is_watchdog": true, "summary": "alive" },
            { "name": "PendingDisk", "severity": "warning", "state": "firing", "host": "board-host", "summary": "disk rising" },
            { "name": "HighMemory", "severity": "critical", "state": "firing", "host": "board-host", "summary": "RAM > 95% on board-host", "source": "alertmanager" },
            { "name": "FlappyAlert", "severity": "warning", "state": "firing", "host": "board-host", "summary": "brief spike" }
        ]),
        300,
    )
    .await;

    let tasks = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await
        .as_array()
        .cloned()
        .unwrap();
    assert_eq!(tasks.len(), 1);
    let mem_id = tasks[0]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        tasks[0]["feedback"]["signature"],
        "alert:HighMemory:board-host"
    );
    assert_eq!(tasks[0]["feedback"]["about"], "alerts");
    assert_eq!(tasks[0]["feedback"]["source"], "signal");
    assert_eq!(tasks[0]["feedback"]["reports"], 1);
    let body = tasks[0]["body"].as_str().unwrap();
    assert!(body.contains("Severity: critical"), "{body}");
    assert!(body.contains("Host: board-host"), "{body}");
    assert!(body.contains("RAM > 95% on board-host"), "{body}");

    // t = 12m: repeat scrape within cooldown does NOT spam tasks or inflate reports.
    t.advance(TimeDelta::minutes(2));
    push_alerts(
        json!([
            { "name": "Watchdog", "severity": "info", "is_watchdog": true, "summary": "alive" },
            { "name": "HighMemory", "severity": "critical", "state": "firing", "host": "board-host", "summary": "RAM > 95% on board-host", "source": "alertmanager" }
        ]),
        300,
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 1);
    assert_eq!(t.get_task(&mem_id).await["feedback"]["reports"], 1);

    // t = 72m (past 1h cooldown): repeat scrape deduplicates against open item, incrementing reports.
    t.advance(TimeDelta::minutes(60));
    push_alerts(
        json!([
            { "name": "Watchdog", "severity": "info", "is_watchdog": true, "summary": "alive" },
            { "name": "HighMemory", "severity": "critical", "state": "firing", "host": "board-host", "summary": "RAM > 95% on board-host", "source": "alertmanager" }
        ]),
        300,
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 1);
    assert_eq!(t.get_task(&mem_id).await["feedback"]["reports"], 2);

    // Recovery: alert disappears -> state resets completely.
    t.advance(TimeDelta::minutes(2));
    push_alerts(
        json!([
            { "name": "Watchdog", "severity": "info", "is_watchdog": true, "summary": "alive" }
        ]),
        300,
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM external_alert_state"), 0);

    // Re-fires later: must stay continuously firing >= 10m again before reporting!
    t.advance(TimeDelta::minutes(2));
    push_alerts(
        json!([
            { "name": "HighMemory", "severity": "critical", "host": "board-host", "summary": "RAM > 95% again", "source": "alertmanager" }
        ]),
        900,
    )
    .await;
    t.advance(TimeDelta::minutes(5));
    let s_early = t.sweep_health_feedback();
    assert!(s_early.filed.is_empty() && s_early.updated.is_empty());
    assert_eq!(t.get_task(&mem_id).await["feedback"]["reports"], 2);

    // Reaching 10m continuous firing on a fresh snapshot triggers via sweeper and deduplicates!
    t.advance(TimeDelta::minutes(5));
    let s_due = t.sweep_health_feedback();
    assert!(s_due.filed.is_empty());
    assert_eq!(s_due.updated.len(), 1);
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 1);
    assert_eq!(t.get_task(&mem_id).await["feedback"]["reports"], 3);
}

#[tokio::test]
async fn launchd_runs_zero_schedule_change_and_pure_calendar_never_falsely_overdue() {
    let t = T::new();
    let base = t.clock.now();
    let nov30_last_run = base - TimeDelta::days(9);

    // 1. Exact `storage.repack` scenario: pure StartCalendarInterval job at runs=0 starts
    //    monthly (Day=1 05:00, expected_interval_secs=None), then 13 days later switches to weekly
    //    Sunday 05:00 (expected_interval_secs=604800) while still at runs=0.
    //    Must reset run_count_observed_at and trust incoming next_run_at instead of clamping to
    //    old_observed + 604800s (6 days in the past).
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.storage.repack",
                "name": "com.example.storage.repack",
                "category": "backup",
                "enabled": true,
                "schedule_human": "Monthly day 1 05:00",
                "schedule_raw": "StartCalendarInterval={\"Day\":1,\"Hour\":5,\"Minute\":0}",
                "state": "ok",
                "last_run_at": iso(nov30_last_run),
                "next_run_at": iso(base + TimeDelta::days(23)),
                "run_count": 0
            }]
        })),
    )
    .await;

    t.advance(TimeDelta::days(13));
    let switch_at = t.clock.now();
    let next_sunday = switch_at + TimeDelta::days(5);
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.storage.repack",
                "name": "com.example.storage.repack",
                "category": "backup",
                "enabled": true,
                "schedule_human": "Sun 05:00",
                "schedule_raw": "StartCalendarInterval={\"Hour\":5,\"Minute\":0,\"Weekday\":0}",
                "expected_interval_secs": 604_800,
                "state": "ok",
                "last_run_at": iso(nov30_last_run),
                "next_run_at": iso(next_sunday),
                "run_count": 0
            }]
        })),
    )
    .await;

    let switched = t
        .ok("GET", "/v1/schedules?q=storage.repack", None, None)
        .await;
    assert_eq!(
        switched["jobs"][0]["state"], "ok",
        "schedule switch at runs=0 must not falsely mark overdue: {switched:?}"
    );
    assert_eq!(switched["jobs"][0]["next_run_at"], iso(next_sunday));
    let observed_ms: i64 = t.count(
        "SELECT run_count_observed_at FROM scheduled_jobs \
         WHERE job_key = 'mac:launchd:com.example.storage.repack'",
    );
    assert_eq!(observed_ms, switch_at.timestamp_millis());

    // 2. Healing an already-stale DB row (where the schedule already changed before deploy, leaving
    //    run_count_observed_at 13 days old and next_run_at clamped to observed + 7d = 6 days past).
    let stale_obs_ms = (switch_at - TimeDelta::days(13)).timestamp_millis();
    let stale_next_ms = (switch_at - TimeDelta::days(6)).timestamp_millis();
    t.exec(&format!(
        "UPDATE scheduled_jobs \
         SET run_count_observed_at = {stale_obs_ms}, next_run_at = {stale_next_ms} \
         WHERE job_key = 'mac:launchd:com.example.storage.repack'"
    ));
    let before_heal = t
        .ok("GET", "/v1/schedules?q=storage.repack", None, None)
        .await;
    assert_eq!(before_heal["jobs"][0]["state"], "overdue");

    // Next normal poll with unchanged weekly schedule heals automatically to incoming next_run_at.
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.storage.repack",
                "name": "com.example.storage.repack",
                "category": "backup",
                "enabled": true,
                "schedule_human": "Sun 05:00",
                "schedule_raw": "StartCalendarInterval={\"Hour\":5,\"Minute\":0,\"Weekday\":0}",
                "expected_interval_secs": 604_800,
                "state": "ok",
                "last_run_at": iso(nov30_last_run),
                "next_run_at": iso(next_sunday),
                "run_count": 0
            }]
        })),
    )
    .await;
    let healed = t
        .ok("GET", "/v1/schedules?q=storage.repack", None, None)
        .await;
    assert_eq!(healed["jobs"][0]["state"], "ok");
    assert_eq!(healed["jobs"][0]["next_run_at"], iso(next_sunday));

    // 3. Pure StartCalendarInterval schedules where the next slot exceeds expected_interval_secs
    //    (e.g. 31-day monthly with 30-day expected_interval_secs, or multi-slot Mon/Fri with 1-day
    //    expected_interval_secs) must NOT be clamped to observed + expected_interval_secs.
    let cal_now = t.clock.now();
    let cal_31d = cal_now + TimeDelta::days(31);
    let cal_4d = cal_now + TimeDelta::days(4);
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "com.example.monthly31",
                    "name": "Monthly 31d",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Monthly day 1 05:00",
                    "schedule_raw": "StartCalendarInterval={\"Day\":1,\"Hour\":5,\"Minute\":0}",
                    "expected_interval_secs": 2_592_000,
                    "state": "ok",
                    "last_run_at": iso(cal_now - TimeDelta::hours(1)),
                    "next_run_at": iso(cal_31d),
                    "run_count": 0
                },
                {
                    "id": "com.example.monfri",
                    "name": "Mon/Fri calendar",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Calendar (2 slots)",
                    "schedule_raw": "StartCalendarInterval=[{\"Hour\":9,\"Minute\":0,\"Weekday\":1},{\"Hour\":9,\"Minute\":0,\"Weekday\":5}]",
                    "expected_interval_secs": 86_400,
                    "state": "ok",
                    "last_run_at": iso(cal_now - TimeDelta::hours(1)),
                    "next_run_at": iso(cal_4d),
                    "last_exit_code": 0,
                    "run_count": 1
                }
            ]
        })),
    )
    .await;
    // Second poll (prev now has had_prior_run=true at runs=0) + advance 2 days (past 1d interval).
    t.advance(TimeDelta::days(2));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "com.example.monthly31",
                    "name": "Monthly 31d",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Monthly day 1 05:00",
                    "schedule_raw": "StartCalendarInterval={\"Day\":1,\"Hour\":5,\"Minute\":0}",
                    "expected_interval_secs": 2_592_000,
                    "state": "ok",
                    "last_run_at": iso(cal_now - TimeDelta::hours(1)),
                    "next_run_at": iso(cal_31d),
                    "run_count": 0
                },
                {
                    "id": "com.example.monfri",
                    "name": "Mon/Fri calendar",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Calendar (2 slots)",
                    "schedule_raw": "StartCalendarInterval=[{\"Hour\":9,\"Minute\":0,\"Weekday\":1},{\"Hour\":9,\"Minute\":0,\"Weekday\":5}]",
                    "expected_interval_secs": 86_400,
                    "state": "ok",
                    "last_run_at": iso(cal_now - TimeDelta::hours(1)),
                    "next_run_at": iso(cal_4d),
                    "last_exit_code": 0,
                    "run_count": 1
                }
            ]
        })),
    )
    .await;
    let monthly = t
        .ok("GET", "/v1/schedules?q=com.example.monthly31", None, None)
        .await;
    assert_eq!(monthly["jobs"][0]["state"], "ok");
    assert_eq!(monthly["jobs"][0]["next_run_at"], iso(cal_31d));
    let monfri = t
        .ok("GET", "/v1/schedules?q=com.example.monfri", None, None)
        .await;
    assert_eq!(monfri["jobs"][0]["state"], "ok");
    assert_eq!(monfri["jobs"][0]["next_run_at"], iso(cal_4d));

    // 4. StartInterval job changing cadence at runs=0 (86400s -> 3600s after 5h) resets its
    //    observation window to change time, and still detects a real stall after 1h + 15m grace.
    let iv_start = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.iv-change",
                "name": "Interval change",
                "category": "sync",
                "enabled": true,
                "schedule_human": "Daily",
                "schedule_raw": "StartInterval=86400",
                "expected_interval_secs": 86_400,
                "state": "ok",
                "last_run_at": iso(iv_start - TimeDelta::days(2)),
                "run_count": 0
            }]
        })),
    )
    .await;
    t.advance(TimeDelta::hours(5));
    let iv_switched = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.iv-change",
                "name": "Interval change",
                "category": "sync",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(iv_start - TimeDelta::days(2)),
                "run_count": 0
            }]
        })),
    )
    .await;
    let iv_ok = t
        .ok("GET", "/v1/schedules?q=com.example.iv-change", None, None)
        .await;
    assert_eq!(iv_ok["jobs"][0]["state"], "ok");
    assert_eq!(
        iv_ok["jobs"][0]["next_run_at"],
        iso(iv_switched + TimeDelta::hours(1))
    );

    t.advance(TimeDelta::minutes(80));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.iv-change",
                "name": "Interval change",
                "category": "sync",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(iv_start - TimeDelta::days(2)),
                "run_count": 0
            }]
        })),
    )
    .await;
    let iv_stalled = t
        .ok("GET", "/v1/schedules?q=com.example.iv-change", None, None)
        .await;
    assert_eq!(iv_stalled["jobs"][0]["state"], "overdue");
}

#[tokio::test]
async fn schedule_overdue_feedback_preserves_cooldown_across_ok_polls_and_clears_on_recovery() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
    });

    let t0 = t.clock.now();
    let refresh_health = || async {
        t.ok(
            "POST",
            "/v1/hosts/mac/health",
            None,
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    };
    refresh_health().await;

    let post_job = |last_run: chrono::DateTime<chrono::Utc>,
                    next_run: chrono::DateTime<chrono::Utc>,
                    run_count: u64| {
        let t = &t;
        async move {
            t.ok(
                "POST",
                "/v1/hosts/mac/schedules",
                None,
                Some(json!({
                    "source": "launchd",
                    "jobs": [{
                        "id": "com.example.cooldown",
                        "name": "Cooldown job",
                        "category": "sync",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "StartInterval=3600",
                        "expected_interval_secs": 3600,
                        "state": "ok",
                        "last_run_at": iso(last_run),
                        "next_run_at": iso(next_run),
                        "last_exit_code": 0,
                        "run_count": run_count
                    }]
                })),
            )
            .await;
        }
    };

    // Seed healthy job with next_run_at = t0 + 1h.
    post_job(t0, t0 + TimeDelta::hours(1), 5).await;
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Advance 80m (past next_run_at + 15m grace): stored state is still "ok", effective is overdue.
    t.advance(TimeDelta::minutes(80));
    refresh_health().await;
    post_job(t0, t0 + TimeDelta::hours(1), 5).await;

    let items = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await
        .as_array()
        .cloned()
        .unwrap();
    assert_eq!(items.len(), 1);
    let fb_id = items[0]["id"].as_str().unwrap().to_owned();
    assert_eq!(items[0]["feedback"]["reports"], 1);
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_jobs \
             WHERE job_key = 'mac:launchd:com.example.cooldown' AND overdue_filed_at IS NOT NULL"
        ),
        1
    );

    // Repeated 60s schedule polls reporting stored state "ok" while still overdue must preserve
    // `overdue_filed_at` and respect HEALTH_FEEDBACK_REPEAT_COOLDOWN_MS (1h) without report storms.
    for _ in 0..4 {
        t.advance(TimeDelta::minutes(1));
        refresh_health().await;
        post_job(t0, t0 + TimeDelta::hours(1), 5).await;
    }
    assert_eq!(
        t.get_task(&fb_id).await["feedback"]["reports"],
        1,
        "repeat Ok->Overdue polls within 1h cooldown must not inflate feedback reports"
    );

    // After 1h cooldown elapses, the next overdue poll records one repeat report and starts a fresh
    // 1h cooldown.
    t.advance(TimeDelta::minutes(60));
    refresh_health().await;
    post_job(t0, t0 + TimeDelta::hours(1), 5).await;
    assert_eq!(t.get_task(&fb_id).await["feedback"]["reports"], 2);

    t.advance(TimeDelta::minutes(1));
    refresh_health().await;
    post_job(t0, t0 + TimeDelta::hours(1), 5).await;
    assert_eq!(t.get_task(&fb_id).await["feedback"]["reports"], 2);

    // Recovery (job runs -> effective_now == Ok) clears `overdue_filed_at`.
    t.advance(TimeDelta::minutes(1));
    let recovered_at = t.clock.now();
    refresh_health().await;
    post_job(recovered_at, recovered_at + TimeDelta::hours(1), 6).await;
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_jobs \
             WHERE job_key = 'mac:launchd:com.example.cooldown' AND overdue_filed_at IS NULL"
        ),
        1
    );

    // Becoming overdue again after recovery files immediately (not blocked by prior cooldown).
    t.advance(TimeDelta::minutes(80));
    refresh_health().await;
    post_job(recovered_at, recovered_at + TimeDelta::hours(1), 6).await;
    assert_eq!(t.get_task(&fb_id).await["feedback"]["reports"], 3);
}

#[tokio::test]
async fn health_overview_deploy_train_extracts_merge_commit_and_legacy_commit_fallback() {
    let t = T::new();
    t.board("app", &[REPO]).await;

    let now_ms = t.clock.now().timestamp_millis();
    let merge_sha = "aaaa1111bbbb2222cccc3333dddd4444eeee5555";
    let legacy_sha = "1111222233334444555566667777888899990000";
    let both_sha = "9999888877776666555544443333222211110000";

    // Keep an active deploy conflict lock so the board appears in `factory.deploy_trains`.
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, title, state, \
             created_at, started_at, updated_at) \
         VALUES ('run-deploy-active', 'app', 'merge', 'managed', 'mac', 'deterministic', \
                 'after-merge-deploy active', 'running', {now_ms}, {now_ms}, {now_ms}); \
         INSERT INTO conflict_locks (key, run_id, max_holders, acquired_at) \
         VALUES ('repo:{REPO}:deploy', 'run-deploy-active', 1, {now_ms});"
    ));

    // 1. Real `DeterministicRunner` outcome shape (`$.merge_commit`).
    let t1 = now_ms - 30_000;
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, title, state, \
             outcome_json, created_at, started_at, ended_at, updated_at) \
         VALUES ('run-deploy-merge-commit', 'app', 'merge', 'managed', 'mac', 'deterministic', \
                 'after-merge-deploy app-1', 'succeeded', \
                 '{{\"status\":\"merged_and_done\",\"pr_url\":\"https://github.com/o/r/pull/1\",\"merge_commit\":\"{merge_sha}\"}}', \
                 {t1}, {t1}, {t1}, {t1});"
    ));

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    let trains = overview["factory"]["deploy_trains"].as_array().unwrap();
    assert_eq!(trains.len(), 1);
    assert_eq!(trains[0]["board"], "app");
    assert_eq!(trains[0]["repo"], REPO);
    assert_eq!(trains[0]["active_lock_holder"], "run-deploy-active");
    assert_eq!(trains[0]["last_deploy_state"], "succeeded");
    assert_eq!(trains[0]["last_deploy_sha"], merge_sha);

    // 2. Legacy outcome shape (`$.commit`) still populates `last_deploy_sha`.
    let t2 = now_ms - 20_000;
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, title, state, \
             outcome_json, created_at, started_at, ended_at, updated_at) \
         VALUES ('run-deploy-legacy', 'app', 'merge', 'managed', 'mac', 'deterministic', \
                 'after-merge-deploy app-2', 'succeeded', \
                 '{{\"status\":\"merged_and_done\",\"commit\":\"{legacy_sha}\"}}', \
                 {t2}, {t2}, {t2}, {t2});"
    ));

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(
        overview["factory"]["deploy_trains"][0]["last_deploy_sha"],
        legacy_sha
    );

    // 3. When both keys exist, `$.merge_commit` takes precedence over legacy `$.commit`.
    let t3 = now_ms - 10_000;
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, title, state, \
             outcome_json, created_at, started_at, ended_at, updated_at) \
         VALUES ('run-deploy-both', 'app', 'merge', 'managed', 'mac', 'deterministic', \
                 'after-merge-deploy app-3', 'succeeded', \
                 '{{\"status\":\"merged_and_done\",\"merge_commit\":\"{both_sha}\",\"commit\":\"{legacy_sha}\"}}', \
                 {t3}, {t3}, {t3}, {t3});"
    ));

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(
        overview["factory"]["deploy_trains"][0]["last_deploy_sha"],
        both_sha
    );

    // 4. Empty string `$.merge_commit` falls back to legacy `$.commit` instead of returning "".
    let t4 = now_ms - 5_000;
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, title, state, \
             outcome_json, created_at, started_at, ended_at, updated_at) \
         VALUES ('run-deploy-empty', 'app', 'merge', 'managed', 'mac', 'deterministic', \
                 'after-merge-deploy app-4', 'succeeded', \
                 '{{\"status\":\"merged_and_done\",\"merge_commit\":\"\",\"commit\":\"{legacy_sha}\"}}', \
                 {t4}, {t4}, {t4}, {t4});"
    ));

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(
        overview["factory"]["deploy_trains"][0]["last_deploy_sha"],
        legacy_sha
    );
}

#[tokio::test]
async fn health_overview_token_analytics_guards_non_string_outcome_model() {
    let t = T::new();
    t.board("app", &[REPO]).await;
    t.register("t3:worker", Some(REPO), Some("main")).await;

    let now_ms = t.clock.now().timestamp_millis();
    let cases = [
        ("run-tok-int", r#"{"model":42}"#, "acp"),
        ("run-tok-float", r#"{"model":3.5}"#, "acp"),
        ("run-tok-bool", r#"{"model":true}"#, "acp"),
        ("run-tok-obj", r#"{"model":{"name":"nested"}}"#, "acp"),
        ("run-tok-arr", r#"{"model":["nested"]}"#, "acp"),
        ("run-tok-null", r#"{"model":null}"#, "acp"),
        ("run-tok-empty", r#"{"model":""}"#, "acp"),
        ("run-tok-root-arr", r#"[1,2,3]"#, "acp"),
        ("run-tok-invalid", "not-json", "acp"),
        ("run-tok-valid", r#"{"model":"gemini-4-neon"}"#, "acp"),
    ];

    for (idx, (run_id, outcome_json, runner)) in cases.iter().enumerate() {
        let ts = now_ms - (idx as i64) * 1_000;
        let escaped = outcome_json.replace('\'', "''");
        t.exec(&format!(
            "INSERT INTO runs (id, board, kind, origin, device, runner, agent_id, state, cost_units, \
                 outcome_json, created_at, started_at, ended_at, updated_at) \
             VALUES ('{run_id}', 'app', 'worker', 'managed', 'mac', '{runner}', 't3:worker', \
                     'succeeded', 1, '{escaped}', {ts}, {ts}, {ts}, {ts}); \
             INSERT INTO run_outcomes (run_id, board, device, kind, terminal_state, tokens_in, \
                 cached_tokens, tokens_out, reasoning_tokens, recorded_at) \
             VALUES ('{run_id}', 'app', 'mac', 'worker', 'succeeded', 1000, 500, 100, 0, {ts});"
        ));
    }

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(overview["tokens"]["runs_with_tokens"], cases.len() as u64);
    let by_model = overview["tokens"]["by_model"].as_array().unwrap();
    assert_eq!(by_model.len(), 2, "by_model: {by_model:?}");
    // Sorted by billable_in DESC: 9 fallback runs ("acp") before 1 valid string run.
    assert_eq!(by_model[0]["key"], "acp");
    assert_eq!(by_model[0]["runs"], 9);
    assert_eq!(by_model[1]["key"], "gemini-4-neon");
    assert_eq!(by_model[1]["runs"], 1);
}

#[tokio::test]
async fn health_overview_deploy_train_guards_non_string_commit_outcomes() {
    let t = T::new();
    t.board("app", &[REPO]).await;

    let now_ms = t.clock.now().timestamp_millis();
    let legacy_sha = "1111222233334444555566667777888899990000";
    let valid_sha = "aaaa1111bbbb2222cccc3333dddd4444eeee5555";

    // Keep an active deploy conflict lock so the board appears in `factory.deploy_trains`.
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, title, state, \
             created_at, started_at, updated_at) \
         VALUES ('run-deploy-active', 'app', 'merge', 'managed', 'mac', 'deterministic', \
                 'after-merge-deploy active', 'running', {now_ms}, {now_ms}, {now_ms}); \
         INSERT INTO conflict_locks (key, run_id, max_holders, acquired_at) \
         VALUES ('repo:{REPO}:deploy', 'run-deploy-active', 1, {now_ms});"
    ));

    let cases: [(&str, String, Option<&str>); 8] = [
        (
            "run-deploy-num-merge",
            r#"{"status":"merged_and_done","merge_commit":12345}"#.to_owned(),
            None,
        ),
        (
            "run-deploy-float-fallback",
            format!(
                r#"{{"status":"merged_and_done","merge_commit":12.5,"commit":"{legacy_sha}"}}"#
            ),
            Some(legacy_sha),
        ),
        (
            "run-deploy-bool-both",
            r#"{"status":"merged_and_done","merge_commit":true,"commit":false}"#.to_owned(),
            None,
        ),
        (
            "run-deploy-obj-fallback",
            format!(
                r#"{{"status":"merged_and_done","merge_commit":{{"sha":"nested"}},"commit":"{legacy_sha}"}}"#
            ),
            Some(legacy_sha),
        ),
        (
            "run-deploy-nonscalar-both",
            r#"{"status":"merged_and_done","merge_commit":["nested"],"commit":{"sha":"nested"}}"#
                .to_owned(),
            None,
        ),
        (
            "run-deploy-num-commit",
            r#"{"status":"merged_and_done","commit":999}"#.to_owned(),
            None,
        ),
        ("run-deploy-invalid-json", "not-json".to_owned(), None),
        (
            "run-deploy-valid-string",
            format!(r#"{{"status":"merged_and_done","merge_commit":"{valid_sha}"}}"#),
            Some(valid_sha),
        ),
    ];

    for (idx, (run_id, outcome_json, expected_sha)) in cases.iter().enumerate() {
        let ts = now_ms - 100_000 + (idx as i64) * 5_000;
        let escaped = outcome_json.replace('\'', "''");
        t.exec(&format!(
            "INSERT INTO runs (id, board, kind, origin, device, runner, title, state, \
                 outcome_json, created_at, started_at, ended_at, updated_at) \
             VALUES ('{run_id}', 'app', 'merge', 'managed', 'mac', 'deterministic', \
                     'after-merge-deploy {run_id}', 'succeeded', '{escaped}', \
                     {ts}, {ts}, {ts}, {ts});"
        ));

        let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
        let actual = overview["factory"]["deploy_trains"][0]["last_deploy_sha"].as_str();
        assert_eq!(actual, *expected_sha, "case {run_id}");
    }
}

#[tokio::test]
async fn health_overview_goal_cooldowns_honors_server_default_and_skips_disabled_boards() {
    let t = T::with(|c| c.defaults.default_goal_review_every_secs = Some(21_600));

    // Autopilot project board inheriting `default_goal_review_every_secs`.
    t.board("inherited", &[REPO]).await;
    t.ok(
        "PATCH",
        "/v1/boards/inherited",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;

    // Autopilot project board with an explicit per-board override.
    t.board("override-board", &[REPO]).await;
    t.ok(
        "PATCH",
        "/v1/boards/override-board",
        None,
        Some(json!({ "autopilot": true, "goal_review_every_secs": 3_600 })),
    )
    .await;

    // Autopilot project board explicitly disabling goal reviews via 0.
    t.board("disabled-zero", &[REPO]).await;
    t.ok(
        "PATCH",
        "/v1/boards/disabled-zero",
        None,
        Some(json!({ "autopilot": true, "goal_review_every_secs": 0 })),
    )
    .await;

    // Inbox board (disabled even with autopilot=true and a positive cadence).
    t.board("inbox-board", &[REPO]).await;
    t.ok(
        "PATCH",
        "/v1/boards/inbox-board",
        None,
        Some(json!({
            "kind": "inbox",
            "autopilot": true,
            "goal_review_every_secs": 3_600
        })),
    )
    .await;

    // Non-autopilot boards: unset should not inherit server default; 0 is disabled;
    // explicit positive per-board cadence still appears.
    t.board("manual-unset", &[REPO]).await;
    t.board("manual-zero", &[REPO]).await;
    t.ok(
        "PATCH",
        "/v1/boards/manual-zero",
        None,
        Some(json!({ "goal_review_every_secs": 0 })),
    )
    .await;
    t.board("manual-explicit", &[REPO]).await;
    t.ok(
        "PATCH",
        "/v1/boards/manual-explicit",
        None,
        Some(json!({ "goal_review_every_secs": 7_200 })),
    )
    .await;

    // Seed a succeeded goal run on `inherited` (started 2h ago, ended 1h ago) so we verify
    // cooldown anchors to completion time and uses the inherited 6h server default.
    let now_ms = t.clock.now().timestamp_millis();
    let started_ms = now_ms - 2 * 3_600 * 1_000;
    let ended_ms = now_ms - 3_600 * 1_000;
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, state, \
             created_at, started_at, ended_at, updated_at) \
         VALUES ('goal-inherited-1', 'inherited', 'goal', 'managed', 'mac', 'acp', 'succeeded', \
                 {started_ms}, {started_ms}, {ended_ms}, {ended_ms});"
    ));

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    let cooldowns = overview["factory"]["goal_cooldowns"].as_array().unwrap();
    let by_board: std::collections::HashMap<&str, &serde_json::Value> = cooldowns
        .iter()
        .map(|entry| (entry["board"].as_str().unwrap(), entry))
        .collect();

    assert!(
        !by_board.contains_key("disabled-zero"),
        "goal_review_every_secs=0 must be excluded: {cooldowns:?}"
    );
    assert!(
        !by_board.contains_key("inbox-board"),
        "inbox board must be excluded: {cooldowns:?}"
    );
    assert!(
        !by_board.contains_key("manual-unset"),
        "non-autopilot board without per-board cadence must be excluded: {cooldowns:?}"
    );
    assert!(
        !by_board.contains_key("manual-zero"),
        "non-autopilot board with goal_review_every_secs=0 must be excluded: {cooldowns:?}"
    );
    assert_eq!(by_board.len(), 3, "{cooldowns:?}");

    let inherited = by_board["inherited"];
    assert_eq!(inherited["autopilot"], true);
    assert_eq!(inherited["every_secs"], 21_600);
    assert_eq!(
        inherited["last_goal_at"],
        iso(t.clock.now() - TimeDelta::hours(1))
    );
    assert_eq!(
        inherited["next_eligible_at"],
        iso(t.clock.now() + TimeDelta::hours(5))
    );
    assert_eq!(inherited["cooldown_remaining_secs"], 5 * 3_600);

    assert_eq!(by_board["override-board"]["every_secs"], 3_600);
    assert_eq!(by_board["manual-explicit"]["autopilot"], false);
    assert_eq!(by_board["manual-explicit"]["every_secs"], 7_200);

    // Server default = 0 disables unset autopilot boards while preserving explicit overrides.
    let t_off = T::with(|c| c.defaults.default_goal_review_every_secs = Some(0));
    t_off.board("unset-off", &[REPO]).await;
    t_off
        .ok(
            "PATCH",
            "/v1/boards/unset-off",
            None,
            Some(json!({ "autopilot": true })),
        )
        .await;
    t_off.board("explicit-on", &[REPO]).await;
    t_off
        .ok(
            "PATCH",
            "/v1/boards/explicit-on",
            None,
            Some(json!({ "autopilot": true, "goal_review_every_secs": 3_600 })),
        )
        .await;

    let overview_off = t_off
        .ok("GET", "/v1/health/overview?days=7", None, None)
        .await;
    let cooldowns_off = overview_off["factory"]["goal_cooldowns"]
        .as_array()
        .unwrap();
    assert_eq!(cooldowns_off.len(), 1, "{cooldowns_off:?}");
    assert_eq!(cooldowns_off[0]["board"], "explicit-on");
    assert_eq!(cooldowns_off[0]["every_secs"], 3_600);
}

#[tokio::test]
async fn health_overview_goal_cooldowns_matches_dispatch_run_states_and_legacy_records() {
    let t = T::with(|c| c.defaults.default_goal_review_every_secs = Some(21_600));
    t.board("app", &[REPO]).await;
    t.register("t3:worker", Some(REPO), Some("main")).await;
    t.ok(
        "PATCH",
        "/v1/boards/app",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    let tid = t.task("t3:worker", "app", "Ship feature").await;

    let now_ms = t.clock.now().timestamp_millis();
    let sec = 1_000_i64;
    let min = 60 * sec;
    let hour = 60 * min;

    // 1. Unstarted pre-run failed/cancelled runs and in-flight queued/running runs must NOT
    //    populate `last_goal_at` or trigger cooldown.
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, state, \
             created_at, started_at, ended_at, updated_at) VALUES \
         ('goal-unstarted-fail', 'app', 'goal', 'managed', 'mac', 'acp', 'failed', \
          {now_ms} - 120000, NULL, {now_ms} - 60000, {now_ms} - 60000), \
         ('goal-unstarted-cancel', 'app', 'goal', 'managed', 'mac', 'acp', 'cancelled', \
          {now_ms} - 90000, NULL, {now_ms} - 30000, {now_ms} - 30000), \
         ('goal-queued', 'app', 'goal', 'managed', 'mac', 'acp', 'queued', \
          {now_ms} - 20000, NULL, NULL, {now_ms} - 20000), \
         ('goal-running', 'app', 'goal', 'managed', 'mac', 'acp', 'running', \
          {now_ms} - 15000, {now_ms} - 10000, NULL, {now_ms} - 10000);"
    ));

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    let entry = &overview["factory"]["goal_cooldowns"][0];
    assert_eq!(entry["board"], "app");
    assert_eq!(entry["every_secs"], 21_600);
    assert!(
        entry.get("last_goal_at").is_none(),
        "unstarted/in-flight goal runs must not set last_goal_at: {entry}"
    );
    assert!(entry.get("next_eligible_at").is_none(), "{entry}");
    assert!(entry.get("cooldown_remaining_secs").is_none(), "{entry}");

    // 2. Succeeded goal run sets cooldown by completion time (`ended_at`), ignoring newer
    //    in-flight / unstarted runs.
    let succ_start = now_ms - 3 * hour;
    let succ_end = now_ms - 2 * hour;
    t.exec(&format!(
        "INSERT INTO runs (id, board, kind, origin, device, runner, state, \
             created_at, started_at, ended_at, updated_at) VALUES \
         ('goal-succeeded', 'app', 'goal', 'managed', 'mac', 'acp', 'succeeded', \
          {succ_start} - 60000, {succ_start}, {succ_end}, {succ_end});"
    ));
    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    let entry = &overview["factory"]["goal_cooldowns"][0];
    assert_eq!(
        entry["last_goal_at"],
        iso(t.clock.now() - TimeDelta::hours(2))
    );
    assert_eq!(entry["cooldown_remaining_secs"], 4 * 3_600);

    // 3. Started failed, preempted, orphaned, and started cancelled runs each advance
    //    `last_goal_at` (matching `dispatch::latest_board_goal_review_times` / agent-board-806).
    for (id, state, started_ago_mins, ended_ago_mins) in [
        ("goal-started-fail", "failed", 90, 60),
        ("goal-preempted", "preempted", 50, 45),
        ("goal-orphaned", "orphaned", 40, 30),
        ("goal-started-cancel", "cancelled", 25, 20),
    ] {
        let s_ms = now_ms - started_ago_mins * min;
        let e_ms = now_ms - ended_ago_mins * min;
        t.exec(&format!(
            "INSERT INTO runs (id, board, kind, origin, device, runner, state, \
                 created_at, started_at, ended_at, updated_at) VALUES \
             ('{id}', 'app', 'goal', 'managed', 'mac', 'acp', '{state}', \
              {s_ms}, {s_ms}, {e_ms}, {e_ms});"
        ));
        let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
        let entry = &overview["factory"]["goal_cooldowns"][0];
        assert_eq!(
            entry["last_goal_at"],
            iso(t.clock.now() - TimeDelta::minutes(ended_ago_mins)),
            "state={state}"
        );
        assert_eq!(
            entry["cooldown_remaining_secs"],
            21_600 - (ended_ago_mins as u64) * 60,
            "state={state}"
        );
    }

    // 4. Legacy `board_updated` goal event advances `last_goal_at`.
    let event_ms = now_ms - 10 * min;
    t.exec(&format!(
        "INSERT INTO events (at, board, actor, type, payload) VALUES \
         ({event_ms}, 'app', 't3:worker', 'board_updated', '{{\"kind\":\"goal\"}}');"
    ));
    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    let entry = &overview["factory"]["goal_cooldowns"][0];
    assert_eq!(
        entry["last_goal_at"],
        iso(t.clock.now() - TimeDelta::minutes(10))
    );
    assert_eq!(entry["cooldown_remaining_secs"], 21_600 - 600);

    // 5. `goal review:` decision note advances `last_goal_at`, and sub-second remaining
    //    cooldown stays non-zero until `next_eligible_at` is reached.
    let note_ms = now_ms - 5 * min;
    t.exec(&format!(
        "INSERT INTO notes (task, agent, kind, text, at) VALUES \
         ('{tid}', 't3:worker', 'decision', 'goal review: backlog healthy', {note_ms});"
    ));
    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    let entry = &overview["factory"]["goal_cooldowns"][0];
    assert_eq!(
        entry["last_goal_at"],
        iso(t.clock.now() - TimeDelta::minutes(5))
    );
    assert_eq!(entry["cooldown_remaining_secs"], 21_600 - 300);

    // Advance to 500ms before cooldown expires -> still 1s remaining, not 0 ("eligible now").
    t.advance(TimeDelta::milliseconds((21_600 - 300) * 1_000 - 500));
    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(
        overview["factory"]["goal_cooldowns"][0]["cooldown_remaining_secs"],
        1
    );

    // Advance the remaining 500ms -> eligible now (0s remaining).
    t.advance(TimeDelta::milliseconds(500));
    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(
        overview["factory"]["goal_cooldowns"][0]["cooldown_remaining_secs"],
        0
    );
}

#[tokio::test]
async fn sleepable_heartbeating_host_flips_asleep_on_stale_heartbeat_during_health_ttl_tail() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
        c.defaults.device_stale_secs = 90;
    });

    // Register a sleepable Mac (`air`) that sends both heartbeats (90s stale) and health reports (300s TTL).
    let (st, v) = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": "air" })))
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/air",
            Some(json!({ "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let t0 = t.clock.now();
    // Health + schedules reported at t0 (ttl=300s -> expires at t0+300s).
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/air/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/air/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [{
                    "id": "com.example.disk-space-alert",
                    "name": "disk-space-alert",
                    "category": "monitoring",
                    "enabled": true,
                    "schedule_human": "Every 10m",
                    "schedule_raw": "StartInterval=600",
                    "expected_interval_secs": 600,
                    "state": "ok",
                    "last_run_at": iso(t0 - TimeDelta::seconds(542)),
                    "next_run_at": iso(t0 + TimeDelta::seconds(58)),
                    "last_exit_code": 0,
                    "run_count": 1276
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Heartbeat at t0+3s, then host goes to sleep before next_run_at (t0+58s).
    t.advance(TimeDelta::seconds(3));
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/air/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Advance 208s -> now = t0+211s (3s past next_run_at + 150s grace = t0+208s).
    // Heartbeat is 208s old (> 90s device_stale_secs), while 300s health snapshot still has 89s left.
    t.advance(TimeDelta::seconds(208));

    let scheds = t
        .ok("GET", "/v1/schedules?q=disk-space-alert", None, None)
        .await;
    let job = &scheds["jobs"][0];
    assert_eq!(job["host_stale"], true, "{job:?}");
    assert_eq!(job["host_asleep"], true, "{job:?}");
    assert_eq!(job["state"], "ok", "{job:?}");

    let overview = t.ok("GET", "/v1/health/overview?days=1", None, None).await;
    let host = overview["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["host"] == "air")
        .expect("air host summary");
    assert_eq!(host["status"], "stale", "{host:?}");
    assert_eq!(host["asleep"], true, "{host:?}");

    let sweep = t.sweep_health_feedback();
    assert!(
        sweep.filed.is_empty(),
        "must not file overdue while asleep: {sweep:?}"
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);
}

#[tokio::test]
async fn sweep_health_feedback_requires_schedule_report_after_overdue_threshold() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
        c.defaults.device_stale_secs = 90;
    });

    // Always-on (non-sleepable) host: overdue filing requires a schedule report for this job
    // past next_run_at + grace, not merely a heartbeat, health snapshot, or another source.
    let (st, v) = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": "box" })))
        .await;
    assert!(st.is_success(), "{st} {v}");

    let t0 = t.clock.now();
    // 300s interval -> grace = max(300/4, 120) = 120s. next_run_at = t0+10s -> overdue after t0+130s.
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/box/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/box/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [{
                    "id": "com.mtgakb.log-archiver",
                    "name": "log-archiver",
                    "category": "maintenance",
                    "enabled": true,
                    "schedule_human": "Every 5m",
                    "schedule_raw": "StartInterval=300",
                    "expected_interval_secs": 300,
                    "state": "ok",
                    "last_run_at": iso(t0 - TimeDelta::seconds(290)),
                    "next_run_at": iso(t0 + TimeDelta::seconds(10)),
                    "last_exit_code": 0,
                    "run_count": 2569
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Last heartbeat at t0+60s (before overdue threshold t0+130s).
    t.advance(TimeDelta::seconds(60));
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/box/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Advance 80s -> now = t0+140s (10s past overdue threshold t0+130s, but heartbeat is only 80s
    // old <= 90s stale and snapshot is 140s old <= 300s TTL). No contact has happened since t0+60s.
    t.advance(TimeDelta::seconds(80));
    let s1 = t.sweep_health_feedback();
    assert!(
        s1.filed.is_empty(),
        "must not file overdue when latest host contact predates next_run_at + grace: {s1:?}"
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Heartbeat, health snapshot, and an unrelated schedule source arriving past next_run_at +
    // grace must NOT file overdue before `launchd` reports this job's post-threshold state.
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/box/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/box/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/box/schedules",
            Some(json!({
                "source": "t3",
                "jobs": [{
                    "id": "scheduled-task:sibling",
                    "name": "sibling",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "{\"type\":\"interval\",\"everyMs\":3600000}",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t.clock.now()),
                    "next_run_at": iso(t.clock.now() + TimeDelta::hours(1)),
                    "run_count": 3
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let s2 = t.sweep_health_feedback();
    assert!(
        s2.filed.is_empty(),
        "heartbeat/health/other-source contact alone must not file overdue on non-sleepable host: {s2:?}"
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Once `launchd` reports this job past the overdue threshold (here arriving just before health
    // refreshes after TTL expiry so `sweep_health_feedback` performs the filing), it DOES file.
    t.advance(TimeDelta::seconds(310));
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/box/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [{
                    "id": "com.mtgakb.log-archiver",
                    "name": "log-archiver",
                    "category": "maintenance",
                    "enabled": true,
                    "schedule_human": "Every 5m",
                    "schedule_raw": "StartInterval=300",
                    "expected_interval_secs": 300,
                    "state": "ok",
                    "last_run_at": iso(t0 - TimeDelta::seconds(290)),
                    "next_run_at": iso(t0 + TimeDelta::seconds(10)),
                    "last_exit_code": 0,
                    "run_count": 2569
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/box/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/box/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let s3 = t.sweep_health_feedback();
    assert_eq!(
        s3.filed.len(),
        1,
        "online non-sleepable host with post-overdue schedule report must file: {s3:?}"
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 1);
}

#[tokio::test]
async fn non_sleepable_host_reconnect_heartbeat_before_schedule_post_does_not_file_overdue() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
        c.defaults.device_stale_secs = 90;
    });

    // Always-on (non-sleepable) Linux host (agent-board-1269):
    // short 2m systemd timers (grace = 120s -> overdue after next_run_at + 120s).
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "worker-linux" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let t0 = t.clock.now();
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/worker-linux/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/worker-linux/heartbeat",
            Some(json!({ "os": "linux", "arch": "x86_64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/worker-linux/schedules",
            Some(json!({
                "source": "systemd",
                "jobs": [
                    {
                        "id": "system:net-watchdog.timer",
                        "name": "net-watchdog.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 2m",
                        "schedule_raw": "OnUnitActiveSec=2min",
                        "expected_interval_secs": 120,
                        "state": "ok",
                        "last_run_at": iso(t0),
                        "next_run_at": iso(t0 + TimeDelta::seconds(120)),
                        "last_exit_code": 0
                    },
                    {
                        "id": "system:stalled-worker.timer",
                        "name": "stalled-worker.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 2m",
                        "schedule_raw": "OnUnitActiveSec=2min",
                        "expected_interval_secs": 120,
                        "state": "ok",
                        "last_run_at": iso(t0),
                        "next_run_at": iso(t0 + TimeDelta::seconds(120)),
                        "last_exit_code": 0
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Tailscale outage prevents schedule/heartbeat delivery until t0+271s (31s past the t0+240s
    // overdue threshold, while the pre-outage 300s health snapshot is still fresh).
    t.advance(TimeDelta::seconds(271));

    // Device heartbeat lands first upon reconnect, 5s before POST /v1/hosts/worker-linux/schedules.
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/worker-linux/heartbeat",
            Some(json!({ "os": "linux", "arch": "x86_64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let pre_scheds = t
        .ok("GET", "/v1/schedules?host=worker-linux", None, None)
        .await;
    for job in pre_scheds["jobs"].as_array().unwrap() {
        assert_eq!(job["host_stale"], false, "{job:?}");
        assert_eq!(job["host_asleep"], false, "{job:?}");
        assert_eq!(job["state"], "overdue", "{job:?}");
    }

    // Even though host_stale is false and now > next_run_at + 120s grace, sweep_health_feedback
    // must NOT file overdue feedback from the reconnect heartbeat before schedules arrive.
    let pre_sched_sweep = t.sweep_health_feedback();
    assert!(
        pre_sched_sweep.filed.is_empty(),
        "reconnect heartbeat before post-outage schedule POST must not file overdue: {pre_sched_sweep:?}"
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // 5s later, the post-reconnect systemd schedule snapshot arrives:
    // - `net-watchdog.timer` kept firing locally throughout the outage -> recovers to `ok` with 0 feedback
    // - `stalled-worker.timer` genuinely never ran during the outage -> files 1 overdue feedback item
    t.advance(TimeDelta::seconds(5));
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/worker-linux/schedules",
            Some(json!({
                "source": "systemd",
                "jobs": [
                    {
                        "id": "system:net-watchdog.timer",
                        "name": "net-watchdog.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 2m",
                        "schedule_raw": "OnUnitActiveSec=2min",
                        "expected_interval_secs": 120,
                        "state": "ok",
                        "last_run_at": iso(t0 + TimeDelta::seconds(240)),
                        "next_run_at": iso(t0 + TimeDelta::seconds(360)),
                        "last_exit_code": 0
                    },
                    {
                        "id": "system:stalled-worker.timer",
                        "name": "stalled-worker.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 2m",
                        "schedule_raw": "OnUnitActiveSec=2min",
                        "expected_interval_secs": 120,
                        "state": "ok",
                        "last_run_at": iso(t0),
                        "next_run_at": iso(t0 + TimeDelta::seconds(120)),
                        "last_exit_code": 0
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let post_sched_sweep = t.sweep_health_feedback();
    assert!(post_sched_sweep.filed.is_empty(), "{post_sched_sweep:?}");
    let items = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await
        .as_array()
        .cloned()
        .unwrap();
    assert_eq!(items.len(), 1, "{items:?}");
    assert_eq!(
        items[0]["feedback"]["signature"],
        "schedule:worker-linux:systemd:system:stalled-worker.timer"
    );
}

#[tokio::test]
async fn launchd_reboot_before_preboot_next_run_anchors_start_interval_to_post_boot_window() {
    let t = T::new();
    let t0 = t.clock.now();
    let preboot_next = t0 + TimeDelta::hours(1);

    // 1. Pure StartInterval=3600 job runs cleanly at t0 (log_mtime = t0, next_run_at = t0 + 1h).
    //    Cover both an upgraded collector (next_run_at omitted at runs=0) and an older collector
    //    that still sends the pre-reboot `log_mtime + StartInterval` while it is in the future.
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "com.example.friction.new-client",
                    "name": "friction (new client)",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(preboot_next),
                    "last_exit_code": 0,
                    "run_count": 12
                },
                {
                    "id": "com.example.friction.old-client",
                    "name": "friction (old client)",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(preboot_next),
                    "last_exit_code": 0,
                    "run_count": 12
                },
                {
                    "id": "com.example.combo.far-cal",
                    "name": "combo far calendar",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly Mon 09:00",
                    "schedule_raw": "StartInterval=3600; StartCalendarInterval={\"Hour\":9,\"Minute\":0,\"Weekday\":1}",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(preboot_next),
                    "last_exit_code": 0,
                    "run_count": 5
                },
                {
                    "id": "com.example.combo.soon-cal",
                    "name": "combo soon calendar",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly Daily 08:00",
                    "schedule_raw": "StartInterval=3600; StartCalendarInterval={\"Hour\":8,\"Minute\":0}",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(preboot_next),
                    "last_exit_code": 0,
                    "run_count": 5
                }
            ]
        })),
    )
    .await;

    // 2. Host reboots 38m later (22m before pre-reboot next_run_at = t0 + 60m); first post-boot
    //    poll arrives at t_boot = t0 + 38m with runs=0 and pre-reboot log_mtime = t0.
    t.advance(TimeDelta::minutes(38));
    let t_boot = t.clock.now();
    let expected_post_boot_next = t_boot + TimeDelta::hours(1);
    let far_cal = t_boot + TimeDelta::hours(4);
    let soon_cal = t_boot + TimeDelta::minutes(30);

    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "com.example.friction.new-client",
                    "name": "friction (new client)",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "run_count": 0
                },
                {
                    "id": "com.example.friction.old-client",
                    "name": "friction (old client)",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(preboot_next),
                    "run_count": 0
                },
                {
                    "id": "com.example.combo.far-cal",
                    "name": "combo far calendar",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly Mon 09:00",
                    "schedule_raw": "StartInterval=3600; StartCalendarInterval={\"Hour\":9,\"Minute\":0,\"Weekday\":1}",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(far_cal),
                    "run_count": 0
                },
                {
                    "id": "com.example.combo.soon-cal",
                    "name": "combo soon calendar",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly Daily 08:00",
                    "schedule_raw": "StartInterval=3600; StartCalendarInterval={\"Hour\":8,\"Minute\":0}",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(soon_cal),
                    "run_count": 0
                }
            ]
        })),
    )
    .await;

    let after_boot = t.ok("GET", "/v1/schedules", None, None).await;
    let by_id = |list: &serde_json::Value, id: &str| {
        list["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"] == id)
            .unwrap()
            .clone()
    };

    for id in [
        "com.example.friction.new-client",
        "com.example.friction.old-client",
        "com.example.combo.far-cal",
    ] {
        let j = by_id(&after_boot, id);
        assert_eq!(j["state"], "ok", "{id}: {j:?}");
        assert_eq!(
            j["next_run_at"],
            iso(expected_post_boot_next),
            "{id} must anchor to post-boot observed + interval, not pre-reboot next_run_at"
        );
    }
    let soon = by_id(&after_boot, "com.example.combo.soon-cal");
    assert_eq!(soon["state"], "ok");
    assert_eq!(
        soon["next_run_at"],
        iso(soon_cal),
        "combined job keeps an earlier calendar slot after reboot"
    );

    // 3. Advance to t0 + 76m (1m past pre-reboot next_run_at + 15m grace, but 22m BEFORE
    //    post-boot interval + grace). Subsequent polls at runs=0 must remain `ok` and keep
    //    `next_run_at` pinned to `t_boot + 1h` (never sliding forward).
    t.advance(TimeDelta::minutes(38));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "com.example.friction.new-client",
                    "name": "friction (new client)",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "run_count": 0
                },
                {
                    "id": "com.example.friction.old-client",
                    "name": "friction (old client)",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "StartInterval=3600",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "run_count": 0
                },
                {
                    "id": "com.example.combo.far-cal",
                    "name": "combo far calendar",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly Mon 09:00",
                    "schedule_raw": "StartInterval=3600; StartCalendarInterval={\"Hour\":9,\"Minute\":0,\"Weekday\":1}",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(far_cal),
                    "run_count": 0
                }
            ]
        })),
    )
    .await;

    let past_preboot = t.ok("GET", "/v1/schedules", None, None).await;
    for id in [
        "com.example.friction.new-client",
        "com.example.friction.old-client",
        "com.example.combo.far-cal",
    ] {
        let j = by_id(&past_preboot, id);
        assert_eq!(
            j["state"], "ok",
            "{id} must NOT be overdue before post-boot interval + grace: {j:?}"
        );
        assert_eq!(j["next_run_at"], iso(expected_post_boot_next));
    }

    // 4. Advance past post-boot interval + 15m grace (t_boot + 76m) while runs stays 0:
    //    genuine post-boot stall MUST be flagged overdue.
    t.advance(TimeDelta::minutes(38));
    let stalled = t.ok("GET", "/v1/schedules", None, None).await;
    for id in [
        "com.example.friction.new-client",
        "com.example.friction.old-client",
        "com.example.combo.far-cal",
    ] {
        let j = by_id(&stalled, id);
        assert_eq!(
            j["state"], "overdue",
            "{id} must become overdue once post-boot interval + grace elapses: {j:?}"
        );
    }

    // 5. Simulate an already-corrupted DB row from before this fix (prev.run_count = 0 with
    //    stale pre-reboot next_run_at still persisted): next poll heals next_run_at to
    //    observed + interval.
    let t_heal_base = t.clock.now();
    let stale_preboot_ms = (t_heal_base + TimeDelta::minutes(10)).timestamp_millis();
    let obs_ms = t_heal_base.timestamp_millis();
    t.exec(&format!(
        "UPDATE scheduled_jobs \
         SET run_count_observed_at = {obs_ms}, next_run_at = {stale_preboot_ms} \
         WHERE job_key = 'mac:launchd:com.example.friction.new-client'"
    ));
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.friction.new-client",
                "name": "friction (new client)",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(t0),
                "run_count": 0
            }]
        })),
    )
    .await;
    let healed = t
        .ok(
            "GET",
            "/v1/schedules?q=com.example.friction.new-client",
            None,
            None,
        )
        .await;
    assert_eq!(healed["jobs"][0]["state"], "ok");
    assert_eq!(
        healed["jobs"][0]["next_run_at"],
        iso(t_heal_base + TimeDelta::hours(1))
    );
}

#[tokio::test]
async fn launchd_single_slot_calendar_rejects_premature_timezone_shifted_next_run() {
    let t = T::new();
    let by_id = |body: &serde_json::Value, id: &str| -> serde_json::Value {
        body["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"] == id)
            .cloned()
            .unwrap_or_else(|| panic!("job {id} not found in {body}"))
    };

    // Baseline poll before the Daily 04:30 run (runs=1).
    let t0 = t.clock.now();
    let prev_day_run = t0 - TimeDelta::hours(23);
    let expected_today = t0 + TimeDelta::hours(1);
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "com.example.disk-space-daily",
                    "name": "com.example.disk-space-daily",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Daily 04:30",
                    "schedule_raw": "StartCalendarInterval={\"Hour\":4,\"Minute\":30}",
                    "expected_interval_secs": 86_400,
                    "state": "ok",
                    "last_run_at": iso(prev_day_run),
                    "next_run_at": iso(expected_today),
                    "last_exit_code": 0,
                    "run_count": 1
                },
                {
                    "id": "com.example.multi-slot",
                    "name": "com.example.multi-slot",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Calendar (2 slots)",
                    "schedule_raw": "StartCalendarInterval=[{\"Hour\":4,\"Minute\":30},{\"Hour\":6,\"Minute\":30}]",
                    "expected_interval_secs": 86_400,
                    "state": "ok",
                    "last_run_at": iso(prev_day_run),
                    "next_run_at": iso(expected_today),
                    "last_exit_code": 0,
                    "run_count": 1
                }
            ]
        })),
    )
    .await;

    // 1. Exact board-feedback-1815 repro: Daily 04:30 fires cleanly at +09:00 (`run_at`), while an
    //    older host binary shifted to +08:00 reports `next_run_at` only 59m46s later.
    //    Multi-slot `StartCalendarInterval=[...]` legitimately has its next slot 2h later.
    t.advance(TimeDelta::hours(1) + TimeDelta::minutes(5));
    let run_at = expected_today + TimeDelta::seconds(14);
    let premature_tz_next = expected_today + TimeDelta::hours(1); // 59m46s after run_at
    let multi_second_slot = expected_today + TimeDelta::hours(2); // legitimate 06:30 slot
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "com.example.disk-space-daily",
                    "name": "com.example.disk-space-daily",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Daily 04:30",
                    "schedule_raw": "StartCalendarInterval={\"Hour\":4,\"Minute\":30}",
                    "expected_interval_secs": 86_400,
                    "state": "ok",
                    "last_run_at": iso(run_at),
                    "next_run_at": iso(premature_tz_next),
                    "last_exit_code": 0,
                    "run_count": 2
                },
                {
                    "id": "com.example.multi-slot",
                    "name": "com.example.multi-slot",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Calendar (2 slots)",
                    "schedule_raw": "StartCalendarInterval=[{\"Hour\":4,\"Minute\":30},{\"Hour\":6,\"Minute\":30}]",
                    "expected_interval_secs": 86_400,
                    "state": "ok",
                    "last_run_at": iso(run_at),
                    "next_run_at": iso(multi_second_slot),
                    "last_exit_code": 0,
                    "run_count": 2
                }
            ]
        })),
    )
    .await;

    let expected_fallback_next = run_at + TimeDelta::hours(24);
    let after_run = t.ok("GET", "/v1/schedules", None, None).await;
    let daily = by_id(&after_run, "com.example.disk-space-daily");
    assert_eq!(daily["state"], "ok");
    assert_eq!(
        daily["next_run_at"],
        iso(expected_fallback_next),
        "single-slot daily job must reject premature TZ-shifted next_run_at and fall back to last_run_at + 24h"
    );
    let multi = by_id(&after_run, "com.example.multi-slot");
    assert_eq!(multi["state"], "ok");
    assert_eq!(
        multi["next_run_at"],
        iso(multi_second_slot),
        "multi-slot array must keep its close second slot"
    );

    // 2. Subsequent poll 5m later from the same older collector (runs unchanged, still sending the
    //    premature 59m46s slot) must NOT pull the pinned next_run_at backwards.
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [
                {
                    "id": "com.example.disk-space-daily",
                    "name": "com.example.disk-space-daily",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Daily 04:30",
                    "schedule_raw": "StartCalendarInterval={\"Hour\":4,\"Minute\":30}",
                    "expected_interval_secs": 86_400,
                    "state": "ok",
                    "last_run_at": iso(run_at),
                    "next_run_at": iso(premature_tz_next),
                    "last_exit_code": 0,
                    "run_count": 2
                },
                {
                    "id": "com.example.multi-slot",
                    "name": "com.example.multi-slot",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Calendar (2 slots)",
                    "schedule_raw": "StartCalendarInterval=[{\"Hour\":4,\"Minute\":30},{\"Hour\":6,\"Minute\":30}]",
                    "expected_interval_secs": 86_400,
                    "state": "ok",
                    "last_run_at": iso(run_at),
                    "next_run_at": iso(multi_second_slot),
                    "last_exit_code": 0,
                    "run_count": 2
                }
            ]
        })),
    )
    .await;

    // 3. Advance to +2h06m after run_at (past premature_tz_next + 1h grace): daily job must stay
    //    `ok` (no false overdue alert!).
    t.advance(TimeDelta::hours(1) + TimeDelta::minutes(56));
    let at_2h06m = t.ok("GET", "/v1/schedules", None, None).await;
    let daily_2h06m = by_id(&at_2h06m, "com.example.disk-space-daily");
    assert_eq!(
        daily_2h06m["state"], "ok",
        "healthy daily job must not be flagged overdue 2h06m after exit 0: {daily_2h06m:?}"
    );
    assert_eq!(daily_2h06m["next_run_at"], iso(expected_fallback_next));

    // 4. Advance past multi-slot second slot + 1h grace (+3h05m after run_at): multi-slot job
    //    MUST flag overdue when its close second slot is missed, while daily job stays ok.
    t.advance(TimeDelta::hours(1));
    let at_3h06m = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(
        by_id(&at_3h06m, "com.example.disk-space-daily")["state"],
        "ok"
    );
    assert_eq!(
        by_id(&at_3h06m, "com.example.multi-slot")["state"],
        "overdue",
        "missed close slot on multi-slot StartCalendarInterval array must flag overdue"
    );

    // 5. Advance past next-day deadline + 1h grace (+25h06m after run_at) without `runs` advancing:
    //    genuinely missed next-day run on the daily job MUST flag overdue.
    t.advance(TimeDelta::hours(22));
    let next_day_missed = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(
        by_id(&next_day_missed, "com.example.disk-space-daily")["state"],
        "overdue",
        "genuinely missed next-day run must flag overdue"
    );

    // 6. Self-healing an already-poisoned DB row (where premature next_run_at was stored before
    //    server deploy) on the next normal poll, plus `incoming_fresh_mtime` without runs delta.
    let heal_run = t.clock.now() - TimeDelta::minutes(5);
    let heal_premature = heal_run + TimeDelta::minutes(59);
    let heal_next_day = heal_run + TimeDelta::hours(25);
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.disk-space-daily",
                "name": "com.example.disk-space-daily",
                "category": "backup",
                "enabled": true,
                "schedule_human": "Daily 04:30",
                "schedule_raw": "StartCalendarInterval={\"Hour\":4,\"Minute\":30}",
                "expected_interval_secs": 86_400,
                "state": "ok",
                "last_run_at": iso(heal_run),
                "next_run_at": iso(heal_premature),
                "last_exit_code": 0,
                "run_count": 2
            }]
        })),
    )
    .await;
    let after_fresh_mtime = t
        .ok("GET", "/v1/schedules?q=disk-space-daily", None, None)
        .await;
    assert_eq!(after_fresh_mtime["jobs"][0]["state"], "ok");
    assert_eq!(
        after_fresh_mtime["jobs"][0]["next_run_at"],
        iso(heal_run + TimeDelta::hours(24)),
        "incoming_fresh_mtime with unchanged runs must also reject premature next_run_at"
    );

    let poisoned_ms = heal_premature.timestamp_millis();
    t.exec(&format!(
        "UPDATE scheduled_jobs SET next_run_at = {poisoned_ms} \
         WHERE job_key = 'mac:launchd:com.example.disk-space-daily'"
    ));
    t.advance(TimeDelta::hours(2));
    let before_heal = t
        .ok("GET", "/v1/schedules?q=disk-space-daily", None, None)
        .await;
    assert_eq!(before_heal["jobs"][0]["state"], "overdue");

    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.disk-space-daily",
                "name": "com.example.disk-space-daily",
                "category": "backup",
                "enabled": true,
                "schedule_human": "Daily 04:30",
                "schedule_raw": "StartCalendarInterval={\"Hour\":4,\"Minute\":30}",
                "expected_interval_secs": 86_400,
                "state": "ok",
                "last_run_at": iso(heal_run),
                "next_run_at": iso(heal_next_day),
                "last_exit_code": 0,
                "run_count": 2
            }]
        })),
    )
    .await;
    let after_heal = t
        .ok("GET", "/v1/schedules?q=disk-space-daily", None, None)
        .await;
    assert_eq!(after_heal["jobs"][0]["state"], "ok");
    assert_eq!(after_heal["jobs"][0]["next_run_at"], iso(heal_next_day));

    // 7. Silent run (`runs` increments without fresh log mtime) also rejects premature next_run_at
    //    and falls back to reported_at + 24h.
    t.advance(TimeDelta::hours(24));
    let silent_report = t.clock.now();
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.disk-space-daily",
                "name": "com.example.disk-space-daily",
                "category": "backup",
                "enabled": true,
                "schedule_human": "Daily 04:30",
                "schedule_raw": "StartCalendarInterval={\"Hour\":4,\"Minute\":30}",
                "expected_interval_secs": 86_400,
                "state": "ok",
                "last_run_at": iso(heal_run),
                "next_run_at": iso(silent_report + TimeDelta::minutes(55)),
                "last_exit_code": 0,
                "run_count": 3
            }]
        })),
    )
    .await;
    let after_silent = t
        .ok("GET", "/v1/schedules?q=disk-space-daily", None, None)
        .await;
    assert_eq!(after_silent["jobs"][0]["state"], "ok");
    assert_eq!(
        after_silent["jobs"][0]["next_run_at"],
        iso(silent_report + TimeDelta::hours(24))
    );
}

#[tokio::test]
async fn lease_hygiene_counts_preempted_managed_run_on_idle_or_paused_agent_as_stale() {
    let t = T::new();
    t.board("app", &[REPO]).await;

    let idle_agent = "t3:preempted-idle";
    let paused_agent = "t3:preempted-paused";
    let resumed_agent = "t3:preempted-resumed";
    for (agent, glob, state) in [
        (idle_agent, "crates/board-server/src/ops/health.rs", "idle"),
        (
            paused_agent,
            "crates/board-server/src/ops/runs.rs",
            "paused",
        ),
        (
            resumed_agent,
            "crates/board-server/src/ops/tasks.rs",
            "idle",
        ),
    ] {
        t.register(agent, Some(REPO), Some("main")).await;
        t.ok(
            "POST",
            "/v1/leases",
            Some(agent),
            Some(json!({ "agent": agent, "repo": REPO, "globs": [glob] })),
        )
        .await;
        let run_id = t
            .ok(
                "POST",
                "/v1/runs",
                None,
                Some(json!({
                    "board": "app",
                    "kind": "worker",
                    "origin": "managed",
                    "device": "mac",
                    "runner": "t3",
                    "agent_id": agent,
                    "state": "running",
                })),
            )
            .await["id"]
            .as_str()
            .unwrap()
            .to_owned();
        t.ok(
            "POST",
            &format!("/v1/agents/{agent}/state"),
            Some(agent),
            Some(json!({ "state": state })),
        )
        .await;
        t.ok(
            "PATCH",
            &format!("/v1/runs/{run_id}"),
            None,
            Some(json!({ "state": "preempted", "reason": "host reboot" })),
        )
        .await;
    }

    // Start a fresh active managed run for `resumed_agent` to confirm the NOT EXISTS active-run
    // guard keeps its lease non-stale despite the earlier preempted run.
    t.ok(
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "app",
            "kind": "worker",
            "origin": "managed",
            "device": "mac",
            "runner": "t3",
            "agent_id": resumed_agent,
            "state": "running",
        })),
    )
    .await;

    assert_eq!(t.state_of(idle_agent), "idle");
    assert_eq!(t.state_of(paused_agent), "paused");
    assert_eq!(t.state_of(resumed_agent), "idle");

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(overview["factory"]["leases"]["active_count"], 3);
    assert_eq!(overview["factory"]["leases"]["stale_holder_count"], 2);
    assert_eq!(overview["incidents"]["stale_leases"], 2);

    let items = overview["factory"]["leases"]["items"].as_array().unwrap();
    let stale_for = |agent: &str| {
        items
            .iter()
            .find(|item| item["agent"] == agent)
            .unwrap_or_else(|| panic!("missing lease hygiene item for {agent}: {items:?}"))
            ["stale_holder"]
            .as_bool()
            .unwrap()
    };
    assert!(stale_for(idle_agent));
    assert!(stale_for(paused_agent));
    assert!(!stale_for(resumed_agent));
}

#[tokio::test]
async fn stale_retired_t3_schedules_prune_after_active_host_lag_and_grace() {
    let t = T::new();
    let t0 = t.clock.now();

    async fn push_launchd(t: &T, at: chrono::DateTime<chrono::Utc>, rc: u64) {
        let body = json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.sync",
                "name": "Sync",
                "category": "sync",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(at),
                "next_run_at": iso(at + TimeDelta::hours(1)),
                "last_exit_code": 0,
                "run_count": rc
            }]
        });
        let (st, v) = t
            .as_user("POST", "/v1/hosts/laptop-air/schedules", Some(body))
            .await;
        assert!(st.is_success(), "{st} {v}");
    }

    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/laptop-air/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    push_launchd(&t, t0, 1).await;
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/laptop-air/schedules",
            Some(json!({
                "source": "t3",
                "jobs": [
                    {
                        "id": "scheduled-task:legacy-retired-job",
                        "name": "Settle idle subagents",
                        "category": "agent_ops",
                        "enabled": true,
                        "schedule_human": "Every 6h",
                        "schedule_raw": "{\"type\":\"interval\",\"everyMs\":21600000}",
                        "expected_interval_secs": 21600,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::hours(5)),
                        "next_run_at": iso(t0 + TimeDelta::hours(1)),
                        "run_count": 152
                    },
                    {
                        "id": "scheduled-task:disabled-legacy",
                        "name": "Retired disabled job",
                        "category": "maintenance",
                        "enabled": false,
                        "schedule_human": "Daily",
                        "schedule_raw": "{\"type\":\"fixed_time\",\"timeOfDay\":\"10:00\"}",
                        "expected_interval_secs": 86400,
                        "state": "disabled",
                        "run_count": 3
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Still under 6h lag: host reports launchd + health, but t3 must not prune yet.
    t.advance(TimeDelta::minutes(359));
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/laptop-air/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    push_launchd(&t, t.clock.now(), 2).await;
    assert_eq!(t.prune_stale_schedules(), 0);
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_jobs WHERE source = 't3' AND stale_since IS NOT NULL"
        ),
        0
    );

    // Cross 6h lag while host is actively reporting launchd + health:
    // the stale t3 job is currently showing overdue, and the first sweep marks `stale_since`
    // without pruning until the 15m observation grace elapses.
    t.advance(TimeDelta::minutes(2));
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/laptop-air/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    push_launchd(&t, t.clock.now(), 3).await;
    let before_prune = t
        .ok("GET", "/v1/schedules?status=overdue", None, None)
        .await;
    assert_eq!(before_prune["summary"]["overdue"], 1);
    assert_eq!(t.prune_stale_schedules(), 0);
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_jobs WHERE source = 't3' AND stale_since IS NOT NULL"
        ),
        2
    );

    // 10m into observation grace (< 15m): still retained.
    t.advance(TimeDelta::minutes(10));
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/laptop-air/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    push_launchd(&t, t.clock.now(), 4).await;
    assert_eq!(t.prune_stale_schedules(), 0);

    // 15m+ of continuous active observation without t3: prunes both t3 rows, cascades history,
    // keeps launchd intact, clears overdue, and emits a durable `schedules_updated` audit event.
    t.advance(TimeDelta::minutes(6));
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/laptop-air/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    push_launchd(&t, t.clock.now(), 5).await;
    assert_eq!(t.prune_stale_schedules(), 2);

    let after = t.ok("GET", "/v1/schedules", None, None).await;
    assert_eq!(after["summary"]["total"], 1);
    assert_eq!(after["summary"]["overdue"], 0);
    assert_eq!(after["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(after["jobs"][0]["source"], "launchd");

    let overview = t.ok("GET", "/v1/health/overview", None, None).await;
    assert_eq!(overview["incidents"]["overdue_jobs"], 0);
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_job_history \
             WHERE job_key LIKE 'laptop-air:t3:%'"
        ),
        0
    );

    let events = t.ok("GET", "/v1/events?limit=20", None, None).await;
    let prune_ev = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "schedules_updated" && e["payload"]["reason"] == "stale_source")
        .expect("expected durable schedules_updated audit event for stale_source prune");
    assert_eq!(prune_ev["actor"], "server");
    assert_eq!(prune_ev["payload"]["host"], "laptop-air");
    assert_eq!(prune_ev["payload"]["source"], "t3");
    assert_eq!(prune_ev["payload"]["pruned"], 2);
    assert!(prune_ev["payload"]["stale_secs"].as_i64().unwrap() >= 6 * 3600);
    assert!(
        prune_ev["payload"]["observed_missing_secs"]
            .as_i64()
            .unwrap()
            >= 15 * 60
    );
    let keys: Vec<&str> = prune_ev["payload"]["job_keys"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(keys.contains(&"laptop-air:t3:scheduled-task:legacy-retired-job"));
}

#[tokio::test]
async fn stale_schedule_pruning_protects_sleep_wake_race_offline_hosts_and_external_collectors() {
    let t = T::new();

    let (st, v) = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": "air" })))
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/air",
            Some(json!({ "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let t0 = t.clock.now();
    t.as_user(
        "POST",
        "/v1/hosts/air/health",
        Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
    )
    .await;
    t.as_user(
        "POST",
        "/v1/hosts/air/schedules",
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.keep",
                "name": "Keep",
                "category": "sync",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(t0),
                "next_run_at": iso(t0 + TimeDelta::hours(1)),
                "run_count": 1
            }]
        })),
    )
    .await;
    t.as_user(
        "POST",
        "/v1/hosts/air/schedules",
        Some(json!({
            "source": "t3",
            "jobs": [{
                "id": "scheduled-task:still-active",
                "name": "Still active",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "{\"type\":\"interval\",\"everyMs\":3600000}",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(t0),
                "next_run_at": iso(t0 + TimeDelta::hours(1)),
                "run_count": 10
            }]
        })),
    )
    .await;

    // 1. Laptop sleeps for 10h; even an external `prometheus` collector reporting for `air`
    //    must NOT count as `air`'s own daemon being awake or prune its schedules.
    t.advance(TimeDelta::hours(10));
    t.as_user(
        "POST",
        "/v1/hosts/air/health",
        Some(json!({ "collector": "prometheus", "ttl_secs": 300 })),
    )
    .await;
    assert_eq!(t.prune_stale_schedules(), 0);
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'air' AND stale_since IS NOT NULL"
        ),
        0
    );

    // 2. Laptop wakes and posts `launchd` + `"host"` health moments before `t3` arrives.
    //    A sweep in that gap marks `stale_since` without pruning, and `t3` arriving clears it.
    let wake = t.clock.now();
    t.as_user(
        "POST",
        "/v1/hosts/air/health",
        Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
    )
    .await;
    t.as_user(
        "POST",
        "/v1/hosts/air/schedules",
        Some(json!({
            "source": "launchd",
            "jobs": [{
                "id": "com.example.keep",
                "name": "Keep",
                "category": "sync",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "StartInterval=3600",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(wake),
                "next_run_at": iso(wake + TimeDelta::hours(1)),
                "run_count": 2
            }]
        })),
    )
    .await;
    assert_eq!(t.prune_stale_schedules(), 0);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'air' AND source = 't3' AND stale_since IS NOT NULL"),
        1
    );

    t.advance(TimeDelta::seconds(5));
    let t3_arrive = t.clock.now();
    t.as_user(
        "POST",
        "/v1/hosts/air/schedules",
        Some(json!({
            "source": "t3",
            "jobs": [{
                "id": "scheduled-task:still-active",
                "name": "Still active",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "{\"type\":\"interval\",\"everyMs\":3600000}",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(t3_arrive),
                "next_run_at": iso(t3_arrive + TimeDelta::hours(1)),
                "run_count": 11
            }]
        })),
    )
    .await;
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'air' AND source = 't3' AND stale_since IS NOT NULL"),
        0
    );

    // 3. Brief wake that misses `t3` followed by sleep clears `stale_since`, so waking again
    //    hours later still requires a fresh 15m continuous active-host observation window.
    t.advance(TimeDelta::hours(7));
    t.as_user(
        "POST",
        "/v1/hosts/air/health",
        Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
    )
    .await;
    assert_eq!(t.prune_stale_schedules(), 0);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'air' AND source = 't3' AND stale_since IS NOT NULL"),
        1
    );
    // Laptop sleeps past 300s TTL -> stale_since resets to NULL.
    t.advance(TimeDelta::minutes(10));
    assert_eq!(t.prune_stale_schedules(), 0);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'air' AND source = 't3' AND stale_since IS NOT NULL"),
        0
    );

    // Waking again starts a fresh 15m grace window (health-only reporting without any schedule
    // source still prunes after 15m continuous active observation).
    t.advance(TimeDelta::minutes(10));
    t.as_user(
        "POST",
        "/v1/hosts/air/health",
        Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
    )
    .await;
    assert_eq!(t.prune_stale_schedules(), 0);
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'air' AND stale_since IS NOT NULL"
        ),
        2
    );
    t.advance(TimeDelta::minutes(16));
    t.as_user(
        "POST",
        "/v1/hosts/air/health",
        Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
    )
    .await;
    // Both `launchd` and `t3` stopped reporting >7h ago while `"host"` health stayed active.
    assert_eq!(t.prune_stale_schedules(), 2);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'air'"),
        0
    );
}

#[tokio::test]
async fn revoked_device_schedules_prune_immediately_and_sweep_once_avoids_stale_overdue_feedback() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
    });
    let t0 = t.clock.now();

    // 1. Revoked device's schedules prune immediately on the next sweep with an audit event.
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "old-mac" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    t.as_user(
        "POST",
        "/v1/hosts/old-mac/schedules",
        Some(json!({
            "source": "t3",
            "jobs": [{
                "id": "scheduled-task:retired-host",
                "name": "Retired host job",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Hourly",
                "schedule_raw": "{\"type\":\"interval\",\"everyMs\":3600000}",
                "expected_interval_secs": 3600,
                "state": "ok",
                "last_run_at": iso(t0),
                "next_run_at": iso(t0 + TimeDelta::hours(1)),
                "run_count": 2
            }]
        })),
    )
    .await;
    let (st, v) = t.as_user("DELETE", "/v1/admin/devices/old-mac", None).await;
    assert!(st.is_success(), "{st} {v}");
    // Revocation itself prunes scheduled_jobs immediately in the same transaction.
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'old-mac'"),
        0
    );
    assert_eq!(t.prune_stale_schedules(), 0);
    let events = t.ok("GET", "/v1/events?limit=20", None, None).await;
    assert!(
        events["events"].as_array().unwrap().iter().any(|e| {
            e["type"] == "schedules_updated"
                && e["payload"]["host"] == "old-mac"
                && e["payload"]["reason"] == "device_revoked"
                && e["payload"]["pruned"] == 1
        }),
        "expected device_revoked schedules_updated event: {events}"
    );
    assert!(
        events["events"].as_array().unwrap().iter().any(|e| {
            e["type"] == "device_updated"
                && e["payload"]["device"] == "old-mac"
                && e["payload"]["pruned_scheduled_jobs"] == 1
        }),
        "expected device_updated pruned_scheduled_jobs count: {events}"
    );

    // Pre-upgrade fallback: if a revoked device still has residual scheduled_jobs rows,
    // `prune_stale_schedules` clears them on the next sweep too.
    let now_ms = t.clock.now().timestamp_millis();
    t.exec(&format!(
        "INSERT INTO scheduled_jobs ( \
             job_key, host, source, job_id, name, category, enabled, schedule_human, \
             schedule_raw, expected_interval_secs, state, reported_at, updated_at \
         ) VALUES ( \
             'old-mac:t3:legacy-pre-upgrade', 'old-mac', 't3', 'legacy-pre-upgrade', \
             'Legacy pre-upgrade job', 'agent_ops', 1, 'Hourly', '0 * * * *', 3600, \
             'ok', {now_ms}, {now_ms} \
         )"
    ));
    assert_eq!(t.prune_stale_schedules(), 1);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'old-mac'"),
        0
    );

    // 2. `sweep_once` runs `prune_stale_schedules` (Phase 3) before `sweep_health_feedback`
    //    so a stale retired t3 source whose grace expires is pruned without filing overdue feedback.
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/hosts/mac/schedules",
        None,
        Some(json!({
            "source": "t3",
            "jobs": [{
                "id": "scheduled-task:orphaned-feedback",
                "name": "Orphaned T3 job",
                "category": "agent_ops",
                "enabled": true,
                "schedule_human": "Every 6h",
                "schedule_raw": "{\"type\":\"interval\",\"everyMs\":21600000}",
                "expected_interval_secs": 21600,
                "state": "ok",
                "last_run_at": iso(t0),
                "next_run_at": iso(t0 + TimeDelta::hours(6)),
                "run_count": 5
            }]
        })),
    )
    .await;

    // Advance 6h10m (past 6h lag, still inside 6h+1h overdue grace so no feedback filed yet),
    // refresh host health, and mark `stale_since`.
    t.advance(TimeDelta::minutes(370));
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    crate::sweep_once(&t.state).await;
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'mac' AND stale_since IS NOT NULL"
        ),
        1
    );

    // Advance 60m (now both past 15m observation grace AND past overdue threshold);
    // refresh host health and run `sweep_once` -> Phase 3 prunes it before health feedback runs.
    t.advance(TimeDelta::minutes(60));
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    crate::sweep_once(&t.state).await;
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'mac'"),
        0
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);
}

#[tokio::test]
async fn revoking_device_prunes_telemetry_alerts_and_schedules_and_keeps_health_healthy() {
    let t = T::new();
    let t0 = t.clock.now();

    for name in ["old-box", "no-sched"] {
        let (st, v) = t
            .as_user("POST", "/v1/admin/devices", Some(json!({ "name": name })))
            .await;
        assert!(st.is_success(), "{st} {v}");
    }

    // Active device `mac` + external non-device host `ext-prom` (no row in `devices`) stay live.
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({
            "collector": "host",
            "ttl_secs": 300,
            "resources": { "cpu_pct": 12.0, "mem_used_gib": 4.0, "mem_total_gib": 16.0 }
        })),
    )
    .await;
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/ext-prom/health",
            Some(json!({
                "collector": "prometheus",
                "ttl_secs": 300,
                "resources": { "cpu_pct": 15.0, "mem_used_gib": 2.0, "mem_total_gib": 8.0 },
                "alerts": [
                    { "name": "Watchdog", "severity": "info", "summary": "ok", "is_watchdog": true }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/ext-prom/schedules",
            Some(json!({
                "source": "cron",
                "jobs": [{
                    "id": "ext-job",
                    "name": "External backup",
                    "category": "backup",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "0 * * * *",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(t0 + TimeDelta::hours(1)),
                    "run_count": 1
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // `old-box` reports 2 health collectors (samples + alerts + backups + certs + storage + vault
    // + versions) and schedules across 2 sources with history and telegram_schedule_alerts rows.
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/old-box/health",
            Some(json!({
                "collector": "host",
                "ttl_secs": 300,
                "resources": { "cpu_pct": 40.0, "mem_used_gib": 8.0, "mem_total_gib": 16.0 },
                "versions": { "board": "0000000old" },
                "storage": [
                    { "name": "old-disk", "backend": "local", "used_gib": 90.0, "quota_gib": 100.0, "warn_pct": 80.0 }
                ],
                "backups": [
                    { "target": "old-db", "state": "failed", "last_success_at": iso(t0), "sla_secs": 86400 }
                ],
                "certs": [
                    { "name": "old-tls", "kind": "tls", "expires_at": iso(t0 + TimeDelta::days(3)), "warn_days": 14, "ok": false }
                ],
                "vault": { "reachable": false, "sealed": true, "audit_ok": false, "agents_running": 0 }
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/old-box/health",
            Some(json!({
                "collector": "alerts",
                "ttl_secs": 300,
                "alerts": [
                    { "name": "OldBoxDown", "severity": "critical", "state": "firing", "host": "old-box", "summary": "down" }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    for (source, job_id, name) in [
        ("t3", "job-a", "T3 job"),
        ("launchd", "job-b", "Launchd job"),
    ] {
        let (st, v) = t
            .as_user(
                "POST",
                "/v1/hosts/old-box/schedules",
                Some(json!({
                    "source": source,
                    "jobs": [{
                        "id": job_id,
                        "name": name,
                        "category": "agent_ops",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "0 * * * *",
                        "expected_interval_secs": 3600,
                        "state": "failing",
                        "last_run_at": iso(t0),
                        "last_exit_code": 1,
                        "last_error": "boom",
                        "run_count": 1
                    }]
                })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
    }
    let now_ms = t0.timestamp_millis();
    t.exec(&format!(
        "INSERT INTO telegram_schedule_alerts (job_key, unhealthy_since, sent_at) \
         SELECT job_key, {now_ms}, {now_ms} FROM scheduled_jobs WHERE host = 'old-box'"
    ));

    // `no-sched` reports a health snapshot with zero scheduled jobs.
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/no-sched/health",
            Some(json!({ "collector": "host", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_snapshots WHERE host = 'old-box'"),
        2
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_samples WHERE host = 'old-box'"),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM external_alert_state WHERE reporter_host = 'old-box'"),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'old-box'"),
        2
    );
    assert!(
        t.count("SELECT COUNT(*) FROM scheduled_job_history WHERE job_key LIKE 'old-box:%'") >= 2
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM telegram_schedule_alerts WHERE job_key LIKE 'old-box:%'"),
        2
    );

    // Revoke `old-box`: all telemetry, alert state, schedules, and FK-cascaded tables clear
    // atomically in the revocation transaction.
    let (st, v) = t.as_user("DELETE", "/v1/admin/devices/old-box", None).await;
    assert_eq!(st.as_u16(), 204, "{v}");

    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_snapshots WHERE host = 'old-box'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_samples WHERE host = 'old-box'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM external_alert_state WHERE reporter_host = 'old-box'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'old-box'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_job_history WHERE job_key LIKE 'old-box:%'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM telegram_schedule_alerts WHERE job_key LIKE 'old-box:%'"),
        0
    );

    // Active device `mac` and external non-device host `ext-prom` are untouched.
    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_snapshots WHERE host = 'mac'"),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_snapshots WHERE host = 'ext-prom'"),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'ext-prom'"),
        1
    );

    // Revoke `no-sched` (has snapshot but zero schedules).
    let (st, v) = t
        .as_user("DELETE", "/v1/admin/devices/no-sched", None)
        .await;
    assert_eq!(st.as_u16(), 204, "{v}");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_snapshots WHERE host = 'no-sched'"),
        0
    );

    // Trail Rule: `schedules_updated` emitted per pruned source for `old-box`, none for
    // `no-sched`; `device_updated` carries exact additive cleanup counts.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=200", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    for source in ["t3", "launchd"] {
        assert!(
            events.iter().any(|e| {
                e["type"] == "schedules_updated"
                    && e["payload"]["host"] == "old-box"
                    && e["payload"]["source"] == source
                    && e["payload"]["reason"] == "device_revoked"
                    && e["payload"]["pruned"] == 1
            }),
            "expected schedules_updated for old-box/{source}: {events:?}"
        );
    }
    assert!(
        !events
            .iter()
            .any(|e| { e["type"] == "schedules_updated" && e["payload"]["host"] == "no-sched" }),
        "must not emit schedules_updated when device had no schedules"
    );
    let old_box_ev = events
        .iter()
        .find(|e| {
            e["type"] == "device_updated"
                && e["payload"]["device"] == "old-box"
                && e["payload"]["fields"] == json!(["revoked_at"])
        })
        .expect("old-box device_updated event");
    assert_eq!(old_box_ev["payload"]["pruned_health_snapshots"], 2);
    assert_eq!(old_box_ev["payload"]["pruned_health_samples"], 1);
    assert_eq!(old_box_ev["payload"]["pruned_external_alerts"], 1);
    assert_eq!(old_box_ev["payload"]["pruned_scheduled_jobs"], 2);

    let no_sched_ev = events
        .iter()
        .find(|e| {
            e["type"] == "device_updated"
                && e["payload"]["device"] == "no-sched"
                && e["payload"]["fields"] == json!(["revoked_at"])
        })
        .expect("no-sched device_updated event");
    assert_eq!(no_sched_ev["payload"]["pruned_health_snapshots"], 1);
    assert_eq!(no_sched_ev["payload"]["pruned_health_samples"], 0);
    assert_eq!(no_sched_ev["payload"]["pruned_external_alerts"], 0);
    assert_eq!(no_sched_ev["payload"]["pruned_scheduled_jobs"], 0);

    // Advance past `old-box`'s old TTL while keeping `mac` and `ext-prom` fresh:
    // `/v1/health/overview` remains `healthy` with 0 stale hosts and keeps `ext-prom`.
    t.advance(TimeDelta::minutes(20));
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/ext-prom/health",
            Some(json!({
                "collector": "prometheus",
                "ttl_secs": 300,
                "alerts": [
                    { "name": "Watchdog", "severity": "info", "summary": "ok", "is_watchdog": true }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(overview["posture"], "healthy", "{overview}");
    assert_eq!(overview["incidents"]["stale_hosts"], 0);
    assert_eq!(overview["incidents"]["firing_alerts"], 0);
    assert_eq!(overview["incidents"]["failing_jobs"], 0);
    let host_names: Vec<&str> = overview["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["host"].as_str().unwrap())
        .collect();
    assert_eq!(host_names, vec!["ext-prom", "mac"]);
    assert!(overview.get("storage").is_none(), "{overview}");
    assert!(overview.get("backups").is_none(), "{overview}");
    assert!(overview.get("certs").is_none(), "{overview}");
    assert!(overview.get("vault").is_none(), "{overview}");
    assert!(overview.get("version_skews").is_none(), "{overview}");
}

#[tokio::test]
async fn pre_upgrade_revoked_device_excluded_from_health_and_feedback_and_cleared_on_recreate() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
        c.defaults.alert_firing_after_secs = 600;
        c.defaults.schedule_failure_threshold = 2;
    });
    let t0 = t.clock.now();

    let (st, v) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "legacy-box" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Seed `legacy-box` (registered device), `mac` (active device), and `ext-collector`
    // (external non-device host absent from `devices`).
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 1800 })),
    )
    .await;
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/legacy-box/health",
            Some(json!({
                "collector": "host",
                "ttl_secs": 1800,
                "resources": { "cpu_pct": 88.0, "mem_used_gib": 14.0, "mem_total_gib": 16.0 },
                "backups": [
                    { "target": "legacy-db", "state": "failed", "last_success_at": iso(t0), "sla_secs": 86400 }
                ],
                "alerts": [
                    { "name": "LegacyAlert", "severity": "critical", "state": "firing", "host": "legacy-box", "summary": "stale revoked host alert" }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/legacy-box/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [{
                    "id": "legacy-fail",
                    "name": "Legacy failing job",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "0 * * * *",
                    "expected_interval_secs": 3600,
                    "state": "failing",
                    "last_run_at": iso(t0),
                    "last_exit_code": 1,
                    "last_error": "legacy boom",
                    "run_count": 1
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    // Put the legacy job over `schedule_failure_threshold` so `sweep_health_feedback` would file
    // if it failed to exclude revoked devices.
    t.exec("UPDATE scheduled_jobs SET consecutive_failures = 3 WHERE host = 'legacy-box'");

    // External non-device collector (no row in `devices`) with its own firing alert and schedule.
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/ext-collector/health",
            Some(json!({
                "collector": "alertmanager",
                "ttl_secs": 1800,
                "alerts": [
                    { "name": "ExtDiskFull", "severity": "warning", "state": "firing", "host": "nas-1", "summary": "NAS > 95%" }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/ext-collector/schedules",
            Some(json!({
                "source": "cron",
                "jobs": [{
                    "id": "ext-sync",
                    "name": "External sync",
                    "category": "sync",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "0 * * * *",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(t0),
                    "next_run_at": iso(t0 + TimeDelta::hours(1)),
                    "run_count": 1
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Simulate a device revoked BEFORE upgrade: `devices.revoked_at` is set while pre-revocation
    // telemetry, samples, alert state, and scheduled_jobs rows remain in SQLite.
    let revoked_ms = t0.timestamp_millis();
    t.exec(&format!(
        "UPDATE devices SET revoked_at = {revoked_ms} WHERE name = 'legacy-box'"
    ));
    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_snapshots WHERE host = 'legacy-box'"),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM external_alert_state WHERE reporter_host = 'legacy-box'"),
        1
    );

    // Advance past `alert_firing_after_secs` (10m) while snapshots are still within TTL (30m).
    t.advance(TimeDelta::minutes(11));

    // 1. `GET /v1/health/overview` and `GET /v1/schedules` exclude `legacy-box` while preserving
    //    external non-device host `ext-collector`.
    let overview = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    let host_names: Vec<&str> = overview["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["host"].as_str().unwrap())
        .collect();
    assert_eq!(host_names, vec!["ext-collector", "mac"]);
    assert!(overview.get("backups").is_none(), "{overview}");
    assert_eq!(overview["incidents"]["failing_jobs"], 0);
    let alert_names: Vec<&str> = overview["alerts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["name"].as_str().unwrap())
        .collect();
    assert_eq!(alert_names, vec!["ExtDiskFull"]);

    let scheds = t.ok("GET", "/v1/schedules", None, None).await;
    let sched_hosts: Vec<&str> = scheds["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h.as_str().unwrap())
        .collect();
    assert_eq!(sched_hosts, vec!["ext-collector"]);

    // 2. `sweep_health_feedback` files feedback for `ext-collector`'s alert and ignores
    //    `legacy-box`'s alert and failing schedule.
    let sweep = t.sweep_health_feedback();
    assert_eq!(sweep.filed.len(), 1, "{sweep:?}");
    let fb_tasks = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await;
    let fb_arr = fb_tasks.as_array().unwrap();
    assert_eq!(fb_arr.len(), 1, "{fb_tasks}");
    assert_eq!(
        fb_arr[0]["feedback"]["signature"],
        "alert:ExtDiskFull:nas-1"
    );

    // 3. Even after `legacy-box`'s snapshot ages past TTL, `/v1/health/overview` does not count
    //    it in `stale_hosts`.
    t.advance(TimeDelta::minutes(30));
    t.ok(
        "POST",
        "/v1/hosts/mac/health",
        None,
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/ext-collector/health",
            Some(json!({ "collector": "alertmanager", "ttl_secs": 300 })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let overview_stale = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(overview_stale["posture"], "healthy", "{overview_stale}");
    assert_eq!(overview_stale["incidents"]["stale_hosts"], 0);

    // 4. Recreating the previously revoked device name via `POST /v1/admin/devices` clears all
    //    residual pre-revocation snapshots, samples, external alerts, and schedules so the new
    //    device starts clean.
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "legacy-box" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_snapshots WHERE host = 'legacy-box'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM host_health_samples WHERE host = 'legacy-box'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM external_alert_state WHERE reporter_host = 'legacy-box'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM scheduled_jobs WHERE host = 'legacy-box'"),
        0
    );

    let devices = t.ok("GET", "/v1/devices", None, None).await;
    let recreated = devices
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == "legacy-box")
        .expect("recreated legacy-box in /v1/devices");
    assert_eq!(recreated["status"], "offline");
    assert_eq!(recreated["status_source"], "heartbeat");
    assert!(recreated["telemetry_at"].is_null(), "{recreated}");

    let overview_after = t.ok("GET", "/v1/health/overview?days=7", None, None).await;
    assert_eq!(overview_after["posture"], "healthy", "{overview_after}");
    assert!(
        !overview_after["hosts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["host"] == "legacy-box"),
        "recreated device must not inherit pre-revocation host_health_snapshots: {overview_after}"
    );
}

#[tokio::test]
async fn sleepable_host_wake_after_sleep_reanchors_healthy_jobs_without_overdue_feedback() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
        c.defaults.device_stale_secs = 90;
    });

    // Register sleepable laptop (`pro`) and non-sleepable control host (`mini`).
    for (name, sleepable) in [("pro", true), ("mini", false)] {
        let (st, v) = t
            .as_user("POST", "/v1/admin/devices", Some(json!({ "name": name })))
            .await;
        assert!(st.is_success(), "{st} {v}");
        if sleepable {
            let (st, v) = t
                .as_user(
                    "PATCH",
                    &format!("/v1/admin/devices/{name}"),
                    Some(json!({ "sleepable": true })),
                )
                .await;
            assert!(st.is_success(), "{st} {v}");
        }
    }

    let t0 = t.clock.now();
    let calendar_slot_1 = t0 + TimeDelta::minutes(30);
    let calendar_slot_2 = t0 + TimeDelta::hours(24) + TimeDelta::minutes(30);

    // Seed healthy jobs on both hosts before sleep.
    for (host, sleepable) in [("pro", true), ("mini", false)] {
        let (st, v) = t
            .as_user(
                "POST",
                &format!("/v1/hosts/{host}/health"),
                Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": sleepable })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "PUT",
                &format!("/v1/devices/{host}/heartbeat"),
                Some(json!({ "os": "macos", "arch": "arm64" })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "POST",
                &format!("/v1/hosts/{host}/schedules"),
                Some(json!({
                    "source": "launchd",
                    "jobs": [
                        {
                            "id": "com.example.log-archiver",
                            "name": "log-archiver",
                            "category": "maintenance",
                            "enabled": true,
                            "schedule_human": "Every 5m",
                            "schedule_raw": "StartInterval=300",
                            "expected_interval_secs": 300,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::seconds(240)),
                            "next_run_at": iso(t0 + TimeDelta::seconds(60)),
                            "last_exit_code": 0,
                            "run_count": 100
                        },
                        {
                            "id": "com.example.combo",
                            "name": "combo-sync",
                            "category": "sync",
                            "enabled": true,
                            "schedule_human": "Every 10m + daily 03:00",
                            "schedule_raw": "StartInterval=600; StartCalendarInterval={\"Hour\":3,\"Minute\":0}",
                            "expected_interval_secs": 600,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::seconds(540)),
                            "next_run_at": iso(t0 + TimeDelta::seconds(60)),
                            "last_exit_code": 0,
                            "run_count": 50
                        },
                        {
                            "id": "com.example.daily-calendar",
                            "name": "daily-calendar",
                            "category": "backup",
                            "enabled": true,
                            "schedule_human": "Daily 03:00",
                            "schedule_raw": "StartCalendarInterval={\"Hour\":3,\"Minute\":0}",
                            "expected_interval_secs": 86400,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::hours(23) - TimeDelta::minutes(30)),
                            "next_run_at": iso(calendar_slot_1),
                            "last_exit_code": 0,
                            "run_count": 10
                        }
                    ]
                })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
    }

    // Both hosts go silent for 2 hours (crossing every pre-sleep next_run_at + grace).
    t.advance(TimeDelta::hours(2));
    let wake1 = t.clock.now();

    // Sleepable `pro` wakes up: heartbeat + health + schedules arrive with unchanged `runs`
    // (launchd hasn't fired the missed jobs yet during/right after wake).
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/pro/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/pro/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/pro/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "com.example.log-archiver",
                        "name": "log-archiver",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "StartInterval=300",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::seconds(240)),
                        "last_exit_code": 0,
                        "run_count": 100
                    },
                    {
                        "id": "com.example.combo",
                        "name": "combo-sync",
                        "category": "sync",
                        "enabled": true,
                        "schedule_human": "Every 10m + daily 03:00",
                        "schedule_raw": "StartInterval=600; StartCalendarInterval={\"Hour\":3,\"Minute\":0}",
                        "expected_interval_secs": 600,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::seconds(540)),
                        "next_run_at": iso(calendar_slot_2),
                        "last_exit_code": 0,
                        "run_count": 50
                    },
                    {
                        "id": "com.example.daily-calendar",
                        "name": "daily-calendar",
                        "category": "backup",
                        "enabled": true,
                        "schedule_human": "Daily 03:00",
                        "schedule_raw": "StartCalendarInterval={\"Hour\":3,\"Minute\":0}",
                        "expected_interval_secs": 86400,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::hours(23) - TimeDelta::minutes(30)),
                        "next_run_at": iso(calendar_slot_2),
                        "last_exit_code": 0,
                        "run_count": 10
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let pro_scheds = t.ok("GET", "/v1/schedules?host=pro", None, None).await;
    let jobs = pro_scheds["jobs"].as_array().unwrap();
    let by_id = |id: &str| {
        jobs.iter()
            .find(|j| j["id"] == id)
            .unwrap_or_else(|| panic!("missing {id}: {jobs:?}"))
    };
    assert_eq!(by_id("com.example.log-archiver")["state"], "ok");
    assert_eq!(
        by_id("com.example.log-archiver")["next_run_at"],
        iso(wake1 + TimeDelta::seconds(300))
    );
    assert_eq!(by_id("com.example.combo")["state"], "ok");
    assert_eq!(
        by_id("com.example.combo")["next_run_at"],
        iso(wake1 + TimeDelta::seconds(600))
    );
    assert_eq!(by_id("com.example.daily-calendar")["state"], "ok");
    assert_eq!(
        by_id("com.example.daily-calendar")["next_run_at"],
        iso(calendar_slot_2)
    );
    let obs_ms: i64 = t.count(
        "SELECT run_count_observed_at FROM scheduled_jobs \
         WHERE job_key = 'pro:launchd:com.example.log-archiver'",
    );
    assert_eq!(obs_ms, wake1.timestamp_millis());

    let sweep1 = t.sweep_health_feedback();
    assert!(
        sweep1.filed.is_empty(),
        "sleepable wake re-anchoring must trigger 0 overdue feedback items: {sweep1:?}"
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Second sleep + Dark Wake cycle (another 3h later) also re-anchors cleanly with 0 feedback.
    t.advance(TimeDelta::hours(3));
    let wake2 = t.clock.now();
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/pro/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "com.example.log-archiver",
                        "name": "log-archiver",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "StartInterval=300",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::seconds(240)),
                        "last_exit_code": 0,
                        "run_count": 100
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let pro_scheds2 = t.ok("GET", "/v1/schedules?host=pro", None, None).await;
    assert_eq!(
        pro_scheds2["jobs"][0]["next_run_at"],
        iso(wake2 + TimeDelta::seconds(300))
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Negative control: non-sleepable `mini` reporting after the same gap does NOT re-anchor and
    // transitions to overdue + files feedback.
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/mini/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/mini/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": false })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/mini/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "com.example.log-archiver",
                        "name": "log-archiver",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "StartInterval=300",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::seconds(240)),
                        "last_exit_code": 0,
                        "run_count": 100
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let mini_scheds = t.ok("GET", "/v1/schedules?host=mini", None, None).await;
    assert_eq!(mini_scheds["jobs"][0]["state"], "overdue");
    assert_eq!(
        mini_scheds["jobs"][0]["next_run_at"],
        iso(t0 + TimeDelta::seconds(60))
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 1);
}

#[tokio::test]
async fn sleepable_host_wake_heartbeat_and_health_before_schedules_do_not_file_overdue() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
        c.defaults.device_stale_secs = 90;
    });

    let (st, v) = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": "air" })))
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/air",
            Some(json!({ "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let t0 = t.clock.now();
    // 300s interval -> grace = 120s, next_run_at = t0+30s -> overdue after t0+150s.
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/air/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/air/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/air/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [{
                    "id": "com.example.config-sync",
                    "name": "config-sync",
                    "category": "sync",
                    "enabled": true,
                    "schedule_human": "Every 5m",
                    "schedule_raw": "StartInterval=300",
                    "expected_interval_secs": 300,
                    "state": "ok",
                    "last_run_at": iso(t0 - TimeDelta::seconds(270)),
                    "next_run_at": iso(t0 + TimeDelta::seconds(30)),
                    "last_exit_code": 0,
                    "run_count": 42
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Sleep 20 minutes across next_run_at + grace.
    t.advance(TimeDelta::minutes(20));
    let wake = t.clock.now();

    // On wake, heartbeat, health snapshot, and an unrelated `t3` schedule batch all arrive
    // BEFORE the post-wake `launchd` schedule report.
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/air/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/air/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/air/schedules",
            Some(json!({
                "source": "t3",
                "jobs": [{
                    "id": "scheduled-task:wake-sibling",
                    "name": "wake-sibling",
                    "category": "agent_ops",
                    "enabled": true,
                    "schedule_human": "Hourly",
                    "schedule_raw": "{\"type\":\"interval\",\"everyMs\":3600000}",
                    "expected_interval_secs": 3600,
                    "state": "ok",
                    "last_run_at": iso(wake),
                    "next_run_at": iso(wake + TimeDelta::hours(1)),
                    "run_count": 3
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    // Even though host_stale/host_asleep are now false and latest_contact_ms is at wake,
    // sweep_health_feedback must NOT file overdue before the post-wake launchd report lands.
    let s1 = t.sweep_health_feedback();
    assert!(
        s1.filed.is_empty(),
        "heartbeat/health/other-source wake race must not file overdue: {s1:?}"
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Seconds later, the post-wake launchd schedule report lands and re-anchors next_run_at.
    t.advance(TimeDelta::seconds(5));
    let sched_wake = t.clock.now();
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/air/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [{
                    "id": "com.example.config-sync",
                    "name": "config-sync",
                    "category": "sync",
                    "enabled": true,
                    "schedule_human": "Every 5m",
                    "schedule_raw": "StartInterval=300",
                    "expected_interval_secs": 300,
                    "state": "ok",
                    "last_run_at": iso(t0 - TimeDelta::seconds(270)),
                    "last_exit_code": 0,
                    "run_count": 42
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let scheds = t.ok("GET", "/v1/schedules?q=config-sync", None, None).await;
    assert_eq!(scheds["jobs"][0]["state"], "ok");
    assert_eq!(
        scheds["jobs"][0]["next_run_at"],
        iso(sched_wake + TimeDelta::seconds(300))
    );
    let s2 = t.sweep_health_feedback();
    assert!(s2.filed.is_empty(), "{s2:?}");
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);
}

#[tokio::test]
async fn sleepable_host_stalled_while_continuously_awake_and_overdue_before_sleep_still_file() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
        c.defaults.device_stale_secs = 90;
    });

    let (st, v) = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": "pro" })))
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/pro",
            Some(json!({ "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let t0 = t.clock.now();
    // 300s interval -> grace = 120s.
    // Job A starts healthy (next_run_at = t0 + 300s, overdue after t0 + 420s).
    // Job B is already stalled near its deadline (next_run_at = t0 + 60s, overdue after t0 + 180s)
    // and will be overdue BEFORE sleep.
    let post_all = |last_a: chrono::DateTime<chrono::Utc>,
                    next_a: Option<chrono::DateTime<chrono::Utc>>,
                    last_b: chrono::DateTime<chrono::Utc>,
                    next_b: Option<chrono::DateTime<chrono::Utc>>,
                    fail_runs: u64| {
        let t = &t;
        async move {
            let (st, v) = t
                .as_user(
                    "PUT",
                    "/v1/devices/pro/heartbeat",
                    Some(json!({ "os": "macos", "arch": "arm64" })),
                )
                .await;
            assert!(st.is_success(), "{st} {v}");
            let (st, v) = t
                .as_user(
                    "POST",
                    "/v1/hosts/pro/health",
                    Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
                )
                .await;
            assert!(st.is_success(), "{st} {v}");
            let mut job_a = json!({
                "id": "com.example.stalled-awake",
                "name": "stalled-awake",
                "category": "maintenance",
                "enabled": true,
                "schedule_human": "Every 5m",
                "schedule_raw": "StartInterval=300",
                "expected_interval_secs": 300,
                "state": "ok",
                "last_run_at": iso(last_a),
                "last_exit_code": 0,
                "run_count": 10
            });
            if let Some(na) = next_a {
                job_a["next_run_at"] = json!(iso(na));
            }
            let mut job_b = json!({
                "id": "com.example.already-overdue",
                "name": "already-overdue",
                "category": "monitoring",
                "enabled": true,
                "schedule_human": "Every 5m",
                "schedule_raw": "StartInterval=300",
                "expected_interval_secs": 300,
                "state": "ok",
                "last_run_at": iso(last_b),
                "last_exit_code": 0,
                "run_count": 20
            });
            if let Some(nb) = next_b {
                job_b["next_run_at"] = json!(iso(nb));
            }
            let job_c = json!({
                "id": "com.example.failing-job",
                "name": "failing-job",
                "category": "backup",
                "enabled": true,
                "schedule_human": "Every 5m",
                "schedule_raw": "StartInterval=300",
                "expected_interval_secs": 300,
                "state": "failing",
                "last_run_at": iso(t0),
                "last_exit_code": 1,
                "last_error": "exit 1",
                "run_count": fail_runs
            });
            let (st, v) = t
                .as_user(
                    "POST",
                    "/v1/hosts/pro/schedules",
                    Some(json!({
                        "source": "launchd",
                        "jobs": [job_a, job_b, job_c]
                    })),
                )
                .await;
            assert!(st.is_success(), "{st} {v}");
        }
    };

    post_all(
        t0,
        Some(t0 + TimeDelta::seconds(300)),
        t0 - TimeDelta::seconds(240),
        Some(t0 + TimeDelta::seconds(60)),
        1,
    )
    .await;
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // 1. Stay continuously awake polling every 60s (<= 90s device_stale_secs) for 8 minutes (480s).
    //    Job B crosses overdue after t0+180s (report at t0+240s); Job A crosses overdue after
    //    t0+420s (report at t0+480s). Both must transition to overdue and file feedback.
    for step in 1..=8 {
        t.advance(TimeDelta::seconds(60));
        let now = t.clock.now();
        let next_a = (t0 + TimeDelta::seconds(300) > now).then_some(t0 + TimeDelta::seconds(300));
        let next_b = (t0 + TimeDelta::seconds(60) > now).then_some(t0 + TimeDelta::seconds(60));
        post_all(t0, next_a, t0 - TimeDelta::seconds(240), next_b, 1).await;
        if step == 3 {
            // At t0+180s neither is strictly past next_run_at + 120s grace yet.
            assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);
        }
        if step == 4 {
            // At t0+240s Job B is confirmed overdue while continuously awake.
            assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 1);
        }
    }

    assert_eq!(
        t.count("SELECT COUNT(*) FROM feedback"),
        2,
        "both continuously-awake stalled jobs must file overdue feedback"
    );
    let fb_b_id: String = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await
        .as_array()
        .unwrap()
        .iter()
        .find(|item| {
            item["feedback"]["signature"] == "schedule:pro:launchd:com.example.already-overdue"
        })
        .expect("feedback item for already-overdue job")["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(t.get_task(&fb_b_id).await["feedback"]["reports"], 1);

    // 2. Host now sleeps for 2 hours (past 1h repeat cooldown) while Job B was ALREADY overdue
    //    prior to sleep, then wakes up with `runs` still unchanged.
    t.advance(TimeDelta::hours(2));
    post_all(t0, None, t0 - TimeDelta::seconds(240), None, 1).await;

    // Job B must NOT be re-anchored: its pre-sleep deadline is preserved, its state stays overdue,
    // and its feedback item records a repeat report. Failing job C also stays failing.
    let scheds = t.ok("GET", "/v1/schedules?host=pro", None, None).await;
    let jobs = scheds["jobs"].as_array().unwrap();
    let job_b = jobs
        .iter()
        .find(|j| j["id"] == "com.example.already-overdue")
        .unwrap();
    assert_eq!(job_b["state"], "overdue", "{job_b:?}");
    assert_eq!(
        job_b["next_run_at"],
        iso(t0 + TimeDelta::seconds(60)),
        "already-overdue job must not re-anchor next_run_at across sleep"
    );
    assert_eq!(
        t.get_task(&fb_b_id).await["feedback"]["reports"],
        2,
        "already-overdue job waking after cooldown must keep filing feedback"
    );
    let job_c = jobs
        .iter()
        .find(|j| j["id"] == "com.example.failing-job")
        .unwrap();
    assert_eq!(job_c["state"], "failing", "{job_c:?}");
}

#[tokio::test]
async fn sleepable_host_systemd_wake_reanchors_and_preserves_until_run_or_next_run_at() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
        c.defaults.device_stale_secs = 90;
    });

    for (name, sleepable) in [("linux-laptop", true), ("linux-runner", false)] {
        let (st, v) = t
            .as_user("POST", "/v1/admin/devices", Some(json!({ "name": name })))
            .await;
        assert!(st.is_success(), "{st} {v}");
        if sleepable {
            let (st, v) = t
                .as_user(
                    "PATCH",
                    &format!("/v1/admin/devices/{name}"),
                    Some(json!({ "sleepable": true })),
                )
                .await;
            assert!(st.is_success(), "{st} {v}");
        }
    }

    let t0 = t.clock.now();
    let stale_disk_next = t0 + TimeDelta::seconds(60);

    // Seed healthy systemd user timers on both hosts before sleep (mirroring board-feedback-1921..1923).
    for (host, sleepable) in [("linux-laptop", true), ("linux-runner", false)] {
        let (st, v) = t
            .as_user(
                "POST",
                &format!("/v1/hosts/{host}/health"),
                Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": sleepable })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "PUT",
                &format!("/v1/devices/{host}/heartbeat"),
                Some(json!({ "os": "linux", "arch": "x86_64" })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "POST",
                &format!("/v1/hosts/{host}/schedules"),
                Some(json!({
                    "source": "systemd",
                    "jobs": [
                        {
                            "id": "user:config-sync.timer",
                            "name": "config-sync.timer",
                            "category": "sync",
                            "enabled": true,
                            "schedule_human": "Every 30m",
                            "schedule_raw": "TimersCalendar={ OnCalendar=*:0/30 ; next_elapse=n/a }",
                            "expected_interval_secs": 1800,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(20)),
                            "last_exit_code": 0
                        },
                        {
                            "id": "user:disk-space-alert.timer",
                            "name": "disk-space-alert.timer",
                            "category": "monitoring",
                            "enabled": true,
                            "schedule_human": "Every 10m",
                            "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=10min ; next_elapse=1min }",
                            "expected_interval_secs": 600,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(9)),
                            "next_run_at": iso(stale_disk_next),
                            "last_exit_code": 0
                        },
                        {
                            "id": "user:fleet-hub-collect-host.timer",
                            "name": "fleet-hub-collect-host.timer",
                            "category": "monitoring",
                            "enabled": true,
                            "schedule_human": "Every 5m",
                            "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=5min ; next_elapse=n/a }",
                            "expected_interval_secs": 300,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(4)),
                            "last_exit_code": 0
                        },
                        {
                            "id": "user:calendar-future.timer",
                            "name": "calendar-future.timer",
                            "category": "maintenance",
                            "enabled": true,
                            "schedule_human": "Hourly",
                            "schedule_raw": "TimersCalendar={ OnCalendar=hourly }",
                            "expected_interval_secs": 3600,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(55)),
                            "next_run_at": iso(t0 + TimeDelta::minutes(5)),
                            "last_exit_code": 0
                        }
                    ]
                })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
    }

    // Both hosts go silent for 2 hours across every pre-sleep deadline + grace.
    t.advance(TimeDelta::hours(2));

    // On wake, heartbeat and health snapshot arrive BEFORE the post-wake systemd schedule report.
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/linux-laptop/heartbeat",
            Some(json!({ "os": "linux", "arch": "x86_64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-laptop/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let pre_sched_sweep = t.sweep_health_feedback();
    assert!(
        pre_sched_sweep.filed.is_empty(),
        "wake heartbeat/health before systemd schedule report must not file overdue: {pre_sched_sweep:?}"
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // 5s later, post-wake systemd schedule report arrives:
    // - config-sync.timer: next_run_at=None, last_run_at unchanged
    // - disk-space-alert.timer: stale pre-sleep next_run_at <= wake, last_run_at unchanged
    // - fleet-hub-collect-host.timer: next_run_at=None, ran once right before sleep (still stale by wake)
    // - calendar-future.timer: real future next_run_at > wake
    t.advance(TimeDelta::seconds(5));
    let wake = t.clock.now();
    let calendar_future_next = wake + TimeDelta::minutes(45);
    let pre_sleep_collect_run = t0 + TimeDelta::minutes(1);
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-laptop/schedules",
            Some(json!({
                "source": "systemd",
                "jobs": [
                    {
                        "id": "user:config-sync.timer",
                        "name": "config-sync.timer",
                        "category": "sync",
                        "enabled": true,
                        "schedule_human": "Every 30m",
                        "schedule_raw": "TimersCalendar={ OnCalendar=*:0/30 ; next_elapse=n/a }",
                        "expected_interval_secs": 1800,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::minutes(20)),
                        "last_exit_code": 0
                    },
                    {
                        "id": "user:disk-space-alert.timer",
                        "name": "disk-space-alert.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 10m",
                        "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=10min ; next_elapse=0s }",
                        "expected_interval_secs": 600,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::minutes(9)),
                        "next_run_at": iso(stale_disk_next),
                        "last_exit_code": 0
                    },
                    {
                        "id": "user:fleet-hub-collect-host.timer",
                        "name": "fleet-hub-collect-host.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=5min ; next_elapse=n/a }",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(pre_sleep_collect_run),
                        "last_exit_code": 0
                    },
                    {
                        "id": "user:calendar-future.timer",
                        "name": "calendar-future.timer",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Hourly",
                        "schedule_raw": "TimersCalendar={ OnCalendar=hourly }",
                        "expected_interval_secs": 3600,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::minutes(55)),
                        "next_run_at": iso(calendar_future_next),
                        "last_exit_code": 0
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let scheds = t
        .ok("GET", "/v1/schedules?host=linux-laptop", None, None)
        .await;
    let jobs = scheds["jobs"].as_array().unwrap();
    let by_id = |id: &str| {
        jobs.iter()
            .find(|j| j["id"] == id)
            .unwrap_or_else(|| panic!("missing {id}: {jobs:?}"))
    };
    assert_eq!(by_id("user:config-sync.timer")["state"], "ok");
    assert_eq!(
        by_id("user:config-sync.timer")["next_run_at"],
        iso(wake + TimeDelta::seconds(1800))
    );
    assert_eq!(by_id("user:disk-space-alert.timer")["state"], "ok");
    assert_eq!(
        by_id("user:disk-space-alert.timer")["next_run_at"],
        iso(wake + TimeDelta::seconds(600))
    );
    assert_eq!(by_id("user:fleet-hub-collect-host.timer")["state"], "ok");
    assert_eq!(
        by_id("user:fleet-hub-collect-host.timer")["next_run_at"],
        iso(wake + TimeDelta::seconds(300))
    );
    assert_eq!(by_id("user:calendar-future.timer")["state"], "ok");
    assert_eq!(
        by_id("user:calendar-future.timer")["next_run_at"],
        iso(calendar_future_next)
    );
    assert_eq!(
        t.count(
            "SELECT run_count_observed_at FROM scheduled_jobs \
             WHERE job_key = 'linux-laptop:systemd:user:config-sync.timer'"
        ),
        wake.timestamp_millis()
    );
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_jobs \
             WHERE job_key = 'linux-laptop:systemd:user:calendar-future.timer' \
               AND run_count_observed_at IS NULL"
        ),
        1
    );
    assert!(t.sweep_health_feedback().filed.is_empty());
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Follow-up poll 60s later while awake (<= 90s device_stale_secs): next_run_at is still
    // None/stale and last_run_at is unchanged (with ephemeral `; next_elapse=...` text drift).
    // The re-anchored next_run_at values must be preserved without sliding forward.
    t.advance(TimeDelta::seconds(60));
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/linux-laptop/heartbeat",
            Some(json!({ "os": "linux", "arch": "x86_64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-laptop/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-laptop/schedules",
            Some(json!({
                "source": "systemd",
                "jobs": [
                    {
                        "id": "user:config-sync.timer",
                        "name": "config-sync.timer",
                        "category": "sync",
                        "enabled": true,
                        "schedule_human": "Every 30m",
                        "schedule_raw": "TimersCalendar={ OnCalendar=*:0/30 ; next_elapse=pending }",
                        "expected_interval_secs": 1800,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::minutes(20)),
                        "last_exit_code": 0
                    },
                    {
                        "id": "user:disk-space-alert.timer",
                        "name": "disk-space-alert.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 10m",
                        "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=10min ; next_elapse=stale }",
                        "expected_interval_secs": 600,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::minutes(9)),
                        "next_run_at": iso(stale_disk_next),
                        "last_exit_code": 0
                    },
                    {
                        "id": "user:fleet-hub-collect-host.timer",
                        "name": "fleet-hub-collect-host.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=5min ; next_elapse=pending }",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(pre_sleep_collect_run),
                        "last_exit_code": 0
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let scheds2 = t
        .ok("GET", "/v1/schedules?host=linux-laptop", None, None)
        .await;
    let jobs2 = scheds2["jobs"].as_array().unwrap();
    let by_id2 = |id: &str| {
        jobs2
            .iter()
            .find(|j| j["id"] == id)
            .unwrap_or_else(|| panic!("missing {id}: {jobs2:?}"))
    };
    assert_eq!(by_id2("user:config-sync.timer")["state"], "ok");
    assert_eq!(
        by_id2("user:config-sync.timer")["next_run_at"],
        iso(wake + TimeDelta::seconds(1800))
    );
    assert_eq!(by_id2("user:disk-space-alert.timer")["state"], "ok");
    assert_eq!(
        by_id2("user:disk-space-alert.timer")["next_run_at"],
        iso(wake + TimeDelta::seconds(600))
    );
    assert_eq!(by_id2("user:fleet-hub-collect-host.timer")["state"], "ok");
    assert_eq!(
        by_id2("user:fleet-hub-collect-host.timer")["next_run_at"],
        iso(wake + TimeDelta::seconds(300))
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Next poll at wake+120s:
    // - config-sync.timer gets a real post-wake next_run_at -> clears synthetic anchor
    // - disk-space-alert.timer runs (last_run_at advances, next_run_at=None) -> clears synthetic anchor
    // - fleet-hub-collect-host.timer stays stalled (next_run_at=None, last_run_at unchanged)
    t.advance(TimeDelta::seconds(60));
    let real_config_next = wake + TimeDelta::seconds(900);
    let disk_post_wake_run = wake + TimeDelta::seconds(115);
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/linux-laptop/heartbeat",
            Some(json!({ "os": "linux", "arch": "x86_64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-laptop/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-laptop/schedules",
            Some(json!({
                "source": "systemd",
                "jobs": [
                    {
                        "id": "user:config-sync.timer",
                        "name": "config-sync.timer",
                        "category": "sync",
                        "enabled": true,
                        "schedule_human": "Every 30m",
                        "schedule_raw": "TimersCalendar={ OnCalendar=*:0/30 }",
                        "expected_interval_secs": 1800,
                        "state": "ok",
                        "last_run_at": iso(t0 - TimeDelta::minutes(20)),
                        "next_run_at": iso(real_config_next),
                        "last_exit_code": 0
                    },
                    {
                        "id": "user:disk-space-alert.timer",
                        "name": "disk-space-alert.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 10m",
                        "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=10min }",
                        "expected_interval_secs": 600,
                        "state": "ok",
                        "last_run_at": iso(disk_post_wake_run),
                        "last_exit_code": 0
                    },
                    {
                        "id": "user:fleet-hub-collect-host.timer",
                        "name": "fleet-hub-collect-host.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=5min ; next_elapse=n/a }",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(pre_sleep_collect_run),
                        "last_exit_code": 0
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let scheds3 = t
        .ok("GET", "/v1/schedules?host=linux-laptop", None, None)
        .await;
    let jobs3 = scheds3["jobs"].as_array().unwrap();
    let by_id3 = |id: &str| {
        jobs3
            .iter()
            .find(|j| j["id"] == id)
            .unwrap_or_else(|| panic!("missing {id}: {jobs3:?}"))
    };
    assert_eq!(by_id3("user:config-sync.timer")["state"], "ok");
    assert_eq!(
        by_id3("user:config-sync.timer")["next_run_at"],
        iso(real_config_next)
    );
    assert_eq!(by_id3("user:disk-space-alert.timer")["state"], "ok");
    assert!(by_id3("user:disk-space-alert.timer")["next_run_at"].is_null());
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM scheduled_jobs \
             WHERE job_key IN ( \
                 'linux-laptop:systemd:user:config-sync.timer', \
                 'linux-laptop:systemd:user:disk-space-alert.timer' \
             ) AND run_count_observed_at IS NULL"
        ),
        2
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Keep polling every 60s while continuously awake through wake+480s (> wake+300s+120s grace).
    // Stalled fleet-hub-collect-host.timer must NOT slide its pinned deadline and MUST file overdue.
    for _ in 0..6 {
        t.advance(TimeDelta::seconds(60));
        let (st, v) = t
            .as_user(
                "PUT",
                "/v1/devices/linux-laptop/heartbeat",
                Some(json!({ "os": "linux", "arch": "x86_64" })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "POST",
                "/v1/hosts/linux-laptop/health",
                Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "POST",
                "/v1/hosts/linux-laptop/schedules",
                Some(json!({
                    "source": "systemd",
                    "jobs": [{
                        "id": "user:fleet-hub-collect-host.timer",
                        "name": "fleet-hub-collect-host.timer",
                        "category": "monitoring",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=5min ; next_elapse=n/a }",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(pre_sleep_collect_run),
                        "last_exit_code": 0
                    }]
                })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
    }

    let stalled = t
        .ok("GET", "/v1/schedules?host=linux-laptop", None, None)
        .await;
    assert_eq!(stalled["jobs"][0]["state"], "overdue", "{stalled}");
    assert_eq!(
        stalled["jobs"][0]["next_run_at"],
        iso(wake + TimeDelta::seconds(300))
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 1);

    let fb_id: String = t
        .ok("GET", "/v1/tasks?board=board-feedback", None, None)
        .await
        .as_array()
        .unwrap()
        .iter()
        .find(|item| {
            item["feedback"]["signature"]
                == "schedule:linux-laptop:systemd:user:fleet-hub-collect-host.timer"
        })
        .expect("feedback for stalled systemd timer")["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(t.get_task(&fb_id).await["feedback"]["reports"], 1);

    // Sleep 2h while fleet-hub-collect-host.timer is ALREADY overdue, then wake: must NOT
    // re-anchor and must record a repeat report.
    t.advance(TimeDelta::hours(2));
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/linux-laptop/heartbeat",
            Some(json!({ "os": "linux", "arch": "x86_64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-laptop/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-laptop/schedules",
            Some(json!({
                "source": "systemd",
                "jobs": [{
                    "id": "user:fleet-hub-collect-host.timer",
                    "name": "fleet-hub-collect-host.timer",
                    "category": "monitoring",
                    "enabled": true,
                    "schedule_human": "Every 5m",
                    "schedule_raw": "TimersMonotonic={ OnUnitActiveSec=5min ; next_elapse=n/a }",
                    "expected_interval_secs": 300,
                    "state": "ok",
                    "last_run_at": iso(pre_sleep_collect_run),
                    "last_exit_code": 0
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let still_overdue = t
        .ok("GET", "/v1/schedules?host=linux-laptop", None, None)
        .await;
    assert_eq!(still_overdue["jobs"][0]["state"], "overdue");
    assert_eq!(
        still_overdue["jobs"][0]["next_run_at"],
        iso(wake + TimeDelta::seconds(300))
    );
    assert_eq!(t.get_task(&fb_id).await["feedback"]["reports"], 2);

    // Negative control: non-sleepable Linux runner waking after the same gap does NOT re-anchor
    // and immediately files overdue feedback.
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/linux-runner/heartbeat",
            Some(json!({ "os": "linux", "arch": "x86_64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-runner/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": false })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/linux-runner/schedules",
            Some(json!({
                "source": "systemd",
                "jobs": [{
                    "id": "user:config-sync.timer",
                    "name": "config-sync.timer",
                    "category": "sync",
                    "enabled": true,
                    "schedule_human": "Every 30m",
                    "schedule_raw": "TimersCalendar={ OnCalendar=*:0/30 ; next_elapse=n/a }",
                    "expected_interval_secs": 1800,
                    "state": "ok",
                    "last_run_at": iso(t0 - TimeDelta::minutes(20)),
                    "last_exit_code": 0
                }]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let runner_scheds = t
        .ok("GET", "/v1/schedules?host=linux-runner", None, None)
        .await;
    assert_eq!(runner_scheds["jobs"][0]["state"], "overdue");
    assert!(runner_scheds["jobs"][0]["next_run_at"].is_null());
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 2);
}

#[tokio::test]
async fn sleepable_host_launchd_pre_sleep_run_and_log_flush_reanchor_on_wake() {
    let t = T::with(|c| {
        c.defaults.health_feedback_enabled = true;
        c.defaults.schedule_overdue_feedback = true;
        c.defaults.device_stale_secs = 90;
    });

    for (name, sleepable) in [("sleepy-mac", true), ("always-on-mac", false)] {
        let (st, v) = t
            .as_user("POST", "/v1/admin/devices", Some(json!({ "name": name })))
            .await;
        assert!(st.is_success(), "{st} {v}");
        if sleepable {
            let (st, v) = t
                .as_user(
                    "PATCH",
                    &format!("/v1/admin/devices/{name}"),
                    Some(json!({ "sleepable": true })),
                )
                .await;
            assert!(st.is_success(), "{st} {v}");
        }
    }

    let t0 = t.clock.now();
    for (host, sleepable) in [("sleepy-mac", true), ("always-on-mac", false)] {
        let (st, v) = t
            .as_user(
                "POST",
                &format!("/v1/hosts/{host}/health"),
                Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": sleepable })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "PUT",
                &format!("/v1/devices/{host}/heartbeat"),
                Some(json!({ "os": "macos", "arch": "arm64" })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "POST",
                &format!("/v1/hosts/{host}/schedules"),
                Some(json!({
                    "source": "launchd",
                    "jobs": [
                        {
                            "id": "com.example.presleep-run",
                            "name": "presleep-run",
                            "category": "maintenance",
                            "enabled": true,
                            "schedule_human": "Every 5m",
                            "schedule_raw": "StartInterval=300",
                            "expected_interval_secs": 300,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(4)),
                            "next_run_at": iso(t0 + TimeDelta::minutes(1)),
                            "last_exit_code": 0,
                            "run_count": 10
                        },
                        {
                            "id": "com.example.presleep-log-flush",
                            "name": "presleep-log-flush",
                            "category": "maintenance",
                            "enabled": true,
                            "schedule_human": "Every 5m",
                            "schedule_raw": "StartInterval=300",
                            "expected_interval_secs": 300,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(4)),
                            "next_run_at": iso(t0 + TimeDelta::minutes(1)),
                            "last_exit_code": 0,
                            "run_count": 10
                        },
                        {
                            "id": "com.example.presleep-combined",
                            "name": "presleep-combined",
                            "category": "sync",
                            "enabled": true,
                            "schedule_human": "Every 5m + 04:00",
                            "schedule_raw": "StartInterval=300, StartCalendarInterval={\"Hour\":4,\"Minute\":0}",
                            "expected_interval_secs": 300,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(4)),
                            "next_run_at": iso(t0 + TimeDelta::minutes(1)),
                            "last_exit_code": 0,
                            "run_count": 10
                        },
                        {
                            "id": "com.example.presleep-calendar",
                            "name": "presleep-calendar",
                            "category": "maintenance",
                            "enabled": true,
                            "schedule_human": "Hourly at :05",
                            "schedule_raw": "StartCalendarInterval={\"Minute\":5}",
                            "expected_interval_secs": 3600,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(55)),
                            "next_run_at": iso(t0 + TimeDelta::minutes(5)),
                            "last_exit_code": 0,
                            "run_count": 10
                        },
                        {
                            "id": "com.example.presleep-calendar-stale",
                            "name": "presleep-calendar-stale",
                            "category": "maintenance",
                            "enabled": true,
                            "schedule_human": "Hourly at :05",
                            "schedule_raw": "StartCalendarInterval={\"Minute\":5}",
                            "expected_interval_secs": 3600,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(55)),
                            "next_run_at": iso(t0 + TimeDelta::minutes(5)),
                            "last_exit_code": 0,
                            "run_count": 10
                        },
                        {
                            "id": "com.example.postwake-run",
                            "name": "postwake-run",
                            "category": "maintenance",
                            "enabled": true,
                            "schedule_human": "Every 5m",
                            "schedule_raw": "StartInterval=300",
                            "expected_interval_secs": 300,
                            "state": "ok",
                            "last_run_at": iso(t0 - TimeDelta::minutes(4)),
                            "next_run_at": iso(t0 + TimeDelta::minutes(1)),
                            "last_exit_code": 0,
                            "run_count": 10
                        }
                    ]
                })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
    }

    // Both Macs go silent for 2 hours across every pre-sleep deadline + grace.
    t.advance(TimeDelta::hours(2));
    let wake = t.clock.now();
    let presleep_run_at = t0 + TimeDelta::seconds(20);
    let presleep_flush_at = t0 + TimeDelta::seconds(15);
    let presleep_combined_at = t0 + TimeDelta::seconds(25);
    let presleep_cal_at = t0 + TimeDelta::minutes(5);
    let postwake_run_at = wake - TimeDelta::seconds(10);
    let future_cal_next = wake + TimeDelta::minutes(40);
    let future_combined_cal_next = wake + TimeDelta::minutes(45);

    // Sleepable Mac wakes: jobs ran or flushed logs between p.reported_at (t0) and lid close
    // (incoming_fresh_mtime == true, runs_delta == 1 or 0), plus one post-wake run control.
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/sleepy-mac/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/sleepy-mac/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/sleepy-mac/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "com.example.presleep-run",
                        "name": "presleep-run",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "StartInterval=300",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(presleep_run_at),
                        "next_run_at": iso(presleep_run_at + TimeDelta::seconds(300)),
                        "last_exit_code": 0,
                        "run_count": 11
                    },
                    {
                        "id": "com.example.presleep-log-flush",
                        "name": "presleep-log-flush",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "StartInterval=300",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(presleep_flush_at),
                        "next_run_at": iso(presleep_flush_at + TimeDelta::seconds(300)),
                        "last_exit_code": 0,
                        "run_count": 10
                    },
                    {
                        "id": "com.example.presleep-combined",
                        "name": "presleep-combined",
                        "category": "sync",
                        "enabled": true,
                        "schedule_human": "Every 5m + 04:00",
                        "schedule_raw": "StartInterval=300, StartCalendarInterval={\"Hour\":4,\"Minute\":0}",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(presleep_combined_at),
                        "next_run_at": iso(future_combined_cal_next),
                        "last_exit_code": 0,
                        "run_count": 11
                    },
                    {
                        "id": "com.example.presleep-calendar",
                        "name": "presleep-calendar",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Hourly at :05",
                        "schedule_raw": "StartCalendarInterval={\"Minute\":5}",
                        "expected_interval_secs": 3600,
                        "state": "ok",
                        "last_run_at": iso(presleep_cal_at),
                        "next_run_at": iso(future_cal_next),
                        "last_exit_code": 0,
                        "run_count": 11
                    },
                    {
                        "id": "com.example.presleep-calendar-stale",
                        "name": "presleep-calendar-stale",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Hourly at :05",
                        "schedule_raw": "StartCalendarInterval={\"Minute\":5}",
                        "expected_interval_secs": 3600,
                        "state": "ok",
                        "last_run_at": iso(presleep_cal_at),
                        "next_run_at": iso(presleep_cal_at + TimeDelta::hours(1)),
                        "last_exit_code": 0,
                        "run_count": 11
                    },
                    {
                        "id": "com.example.postwake-run",
                        "name": "postwake-run",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "StartInterval=300",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(postwake_run_at),
                        "next_run_at": iso(postwake_run_at + TimeDelta::seconds(300)),
                        "last_exit_code": 0,
                        "run_count": 11
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let scheds = t
        .ok("GET", "/v1/schedules?host=sleepy-mac", None, None)
        .await;
    let jobs = scheds["jobs"].as_array().unwrap();
    let by_id = |id: &str| {
        jobs.iter()
            .find(|j| j["id"] == id)
            .unwrap_or_else(|| panic!("missing {id}: {jobs:?}"))
    };

    // Pre-sleep run (runs_delta == 1): preserves last_run_at, re-anchors next_run_at to wake+300s.
    assert_eq!(by_id("com.example.presleep-run")["state"], "ok");
    assert_eq!(
        by_id("com.example.presleep-run")["last_run_at"],
        iso(presleep_run_at)
    );
    assert_eq!(
        by_id("com.example.presleep-run")["next_run_at"],
        iso(wake + TimeDelta::seconds(300))
    );
    assert_eq!(
        t.count(
            "SELECT at FROM scheduled_job_history \
             WHERE job_key = 'sleepy-mac:launchd:com.example.presleep-run' \
             ORDER BY id DESC LIMIT 1"
        ),
        presleep_run_at.timestamp_millis(),
        "pre-sleep run history entry must preserve incoming_last_run_ms"
    );

    // Pre-sleep log flush (runs unchanged): preserves last_run_at, re-anchors next_run_at to wake+300s.
    assert_eq!(by_id("com.example.presleep-log-flush")["state"], "ok");
    assert_eq!(
        by_id("com.example.presleep-log-flush")["last_run_at"],
        iso(presleep_flush_at)
    );
    assert_eq!(
        by_id("com.example.presleep-log-flush")["next_run_at"],
        iso(wake + TimeDelta::seconds(300))
    );

    // Pre-sleep combined run: re-anchors to wake+300s instead of pre-sleep last_run_at+300s.
    assert_eq!(by_id("com.example.presleep-combined")["state"], "ok");
    assert_eq!(
        by_id("com.example.presleep-combined")["last_run_at"],
        iso(presleep_combined_at)
    );
    assert_eq!(
        by_id("com.example.presleep-combined")["next_run_at"],
        iso(wake + TimeDelta::seconds(300))
    );

    // Pre-sleep pure calendar run: preserves real future calendar slot; falls back to wake+interval
    // when incoming_next_run_at is stale (<= wake).
    assert_eq!(by_id("com.example.presleep-calendar")["state"], "ok");
    assert_eq!(
        by_id("com.example.presleep-calendar")["last_run_at"],
        iso(presleep_cal_at)
    );
    assert_eq!(
        by_id("com.example.presleep-calendar")["next_run_at"],
        iso(future_cal_next)
    );
    assert_eq!(by_id("com.example.presleep-calendar-stale")["state"], "ok");
    assert_eq!(
        by_id("com.example.presleep-calendar-stale")["last_run_at"],
        iso(presleep_cal_at)
    );
    assert_eq!(
        by_id("com.example.presleep-calendar-stale")["next_run_at"],
        iso(wake + TimeDelta::seconds(3600))
    );

    // Genuine post-wake run: next_run_at is already > wake, so it is NOT pushed out to wake+300s.
    assert_eq!(by_id("com.example.postwake-run")["state"], "ok");
    assert_eq!(
        by_id("com.example.postwake-run")["last_run_at"],
        iso(postwake_run_at)
    );
    assert_eq!(
        by_id("com.example.postwake-run")["next_run_at"],
        iso(postwake_run_at + TimeDelta::seconds(300))
    );

    assert!(t.sweep_health_feedback().filed.is_empty());
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 0);

    // Keep polling every 60s while continuously awake through wake+480s (> wake+300s+120s grace).
    // Pinned re-anchored deadlines must not slide forward and stalled jobs must file overdue.
    for _ in 0..8 {
        t.advance(TimeDelta::seconds(60));
        let (st, v) = t
            .as_user(
                "PUT",
                "/v1/devices/sleepy-mac/heartbeat",
                Some(json!({ "os": "macos", "arch": "arm64" })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "POST",
                "/v1/hosts/sleepy-mac/health",
                Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": true })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
        let (st, v) = t
            .as_user(
                "POST",
                "/v1/hosts/sleepy-mac/schedules",
                Some(json!({
                    "source": "launchd",
                    "jobs": [
                        {
                            "id": "com.example.presleep-run",
                            "name": "presleep-run",
                            "category": "maintenance",
                            "enabled": true,
                            "schedule_human": "Every 5m",
                            "schedule_raw": "StartInterval=300",
                            "expected_interval_secs": 300,
                            "state": "ok",
                            "last_run_at": iso(presleep_run_at),
                            "next_run_at": iso(presleep_run_at + TimeDelta::seconds(300)),
                            "last_exit_code": 0,
                            "run_count": 11
                        },
                        {
                            "id": "com.example.presleep-log-flush",
                            "name": "presleep-log-flush",
                            "category": "maintenance",
                            "enabled": true,
                            "schedule_human": "Every 5m",
                            "schedule_raw": "StartInterval=300",
                            "expected_interval_secs": 300,
                            "state": "ok",
                            "last_run_at": iso(presleep_flush_at),
                            "next_run_at": iso(presleep_flush_at + TimeDelta::seconds(300)),
                            "last_exit_code": 0,
                            "run_count": 10
                        }
                    ]
                })),
            )
            .await;
        assert!(st.is_success(), "{st} {v}");
    }

    let stalled = t
        .ok("GET", "/v1/schedules?host=sleepy-mac", None, None)
        .await;
    let stalled_jobs = stalled["jobs"].as_array().unwrap();
    for id in ["com.example.presleep-run", "com.example.presleep-log-flush"] {
        let j = stalled_jobs.iter().find(|j| j["id"] == id).unwrap();
        assert_eq!(j["state"], "overdue", "{j:?}");
        assert_eq!(j["next_run_at"], iso(wake + TimeDelta::seconds(300)));
    }
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 2);

    // Negative control: non-sleepable Mac with the same gap and pre-sleep run/log flush does NOT
    // re-anchor and immediately files overdue feedback.
    let (st, v) = t
        .as_user(
            "PUT",
            "/v1/devices/always-on-mac/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/always-on-mac/health",
            Some(json!({ "collector": "host", "ttl_secs": 300, "sleepable": false })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");
    let (st, v) = t
        .as_user(
            "POST",
            "/v1/hosts/always-on-mac/schedules",
            Some(json!({
                "source": "launchd",
                "jobs": [
                    {
                        "id": "com.example.presleep-run",
                        "name": "presleep-run",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "StartInterval=300",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(presleep_run_at),
                        "next_run_at": iso(presleep_run_at + TimeDelta::seconds(300)),
                        "last_exit_code": 0,
                        "run_count": 11
                    },
                    {
                        "id": "com.example.presleep-log-flush",
                        "name": "presleep-log-flush",
                        "category": "maintenance",
                        "enabled": true,
                        "schedule_human": "Every 5m",
                        "schedule_raw": "StartInterval=300",
                        "expected_interval_secs": 300,
                        "state": "ok",
                        "last_run_at": iso(presleep_flush_at),
                        "next_run_at": iso(presleep_flush_at + TimeDelta::seconds(300)),
                        "last_exit_code": 0,
                        "run_count": 10
                    }
                ]
            })),
        )
        .await;
    assert!(st.is_success(), "{st} {v}");

    let non_sleep_scheds = t
        .ok("GET", "/v1/schedules?host=always-on-mac", None, None)
        .await;
    let non_sleep_jobs = non_sleep_scheds["jobs"].as_array().unwrap();
    let ns_run = non_sleep_jobs
        .iter()
        .find(|j| j["id"] == "com.example.presleep-run")
        .unwrap();
    assert_eq!(ns_run["state"], "overdue", "{ns_run:?}");
    assert_eq!(
        ns_run["next_run_at"],
        iso(presleep_run_at + TimeDelta::seconds(300))
    );
    let ns_flush = non_sleep_jobs
        .iter()
        .find(|j| j["id"] == "com.example.presleep-log-flush")
        .unwrap();
    assert_eq!(ns_flush["state"], "overdue", "{ns_flush:?}");
    assert_eq!(
        ns_flush["next_run_at"],
        iso(presleep_flush_at + TimeDelta::seconds(300))
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM feedback"), 4);
}
