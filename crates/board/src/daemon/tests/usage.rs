use super::*;

#[tokio::test]
async fn refresh_usage_routes_by_source_avoids_fallback_follows_trap_and_downgrades_on_404() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-24T12:00:00Z".parse().unwrap();
    let antigravity_cache = dir.path().join("antigravity.json");
    let claude_cache = dir.path().join("claudeAgent.json");

    // 1. Antigravity daemon with no antigravity/default reading yet falls back to
    //    anthropic/default on poll, sets usage_from_fallback=true, and then STILL accepts
    //    a genuine lower-usage Antigravity local snapshot (not blocked by follows()).
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/usage/buckets".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!([{
                "provider": "anthropic",
                "account": "default",
                "five_hour": { "percent": 85.0, "resets_at": "2026-11-24T16:00:00Z" },
                "seven_day": { "percent": 60.0, "resets_at": "2026-11-29T12:00:00Z" },
                "read_at": "2026-11-24T11:59:00Z",
                "device": "other-mac",
                "reserve": 5.0
            }]),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "provider": "antigravity",
                "account": "default",
                "five_hour": { "percent": 10.0, "resets_at": "2026-11-24T15:00:00Z" },
                "seven_day": { "percent": 20.0, "resets_at": "2026-11-27T12:00:00Z" },
                "read_at": "2026-11-24T11:59:30Z",
                "device": "test-mac",
                "reserve": 5.0
            }),
        ),
    );

    let ag_cfg = Config {
        thread_model: Some(crate::config::ThreadModel {
            provider: "antigravity".to_owned(),
            model: "gemini-4-neon".to_owned(),
            options: BTreeMap::new(),
        }),
        ..Config::default()
    };
    let mut daemon = srv.make_daemon(
        &home,
        ag_cfg.clone(),
        UsageSource::Antigravity {
            cli_bin: None,
            snapshots: vec![antigravity_cache.clone()],
        },
    );
    daemon.refresh_usage(now).await;
    assert!(daemon.usage_from_fallback);
    assert_eq!(
        daemon.usage.as_ref().unwrap().five_hour.unwrap().percent,
        85.0
    );

    // Now write a lower-usage local Antigravity snapshot (10% / 20%, earlier reset).
    // Because usage_from_fallback is true, follows() must NOT reject it!
    std::fs::write(
        &antigravity_cache,
        serde_json::json!({
            "driver": "antigravity",
            "instanceId": "antigravity",
            "usageLimits": {
                "checkedAt": "2026-11-24T11:59:30Z",
                "credentialFingerprint": "fp-test",
                "windows": [
                    { "id": "gemini-5h", "kind": "session", "usedPercent": 10.0, "resetsAt": "2026-11-24T15:00:00Z" },
                    { "id": "gemini-weekly", "kind": "weekly", "usedPercent": 20.0, "resetsAt": "2026-11-27T12:00:00Z" }
                ]
            }
        })
        .to_string(),
    )
    .unwrap();
    daemon.refresh_usage(now).await;
    assert!(!daemon.usage_from_fallback);
    assert_eq!(
        daemon.usage.as_ref().unwrap().five_hour.unwrap().percent,
        10.0
    );
    assert!(
        srv.requests
            .lock()
            .unwrap()
            .contains(&("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned())),
        "expected PUT /v1/usage/antigravity/default: {:?}",
        srv.requests.lock().unwrap()
    );

    // 2. A ClaudeCode usage source on a non-anthropic config must report to
    //    /v1/usage/anthropic/default, NEVER poisoning /v1/usage/antigravity/default.
    srv.requests.lock().unwrap().clear();
    srv.responses.lock().unwrap().insert(
        ("PUT".to_owned(), "/v1/usage/anthropic/default".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "provider": "anthropic",
                "account": "default",
                "five_hour": { "percent": 42.0, "resets_at": "2026-11-24T16:00:00Z" },
                "read_at": "2026-11-24T11:59:40Z",
                "device": "test-mac"
            }),
        ),
    );
    std::fs::write(
        &claude_cache,
        serde_json::json!({
            "driver": "claudeAgent",
            "auth": { "workspaceId": "ws-1" },
            "usageLimits": {
                "checkedAt": "2026-11-24T11:59:40Z",
                "windows": [
                    { "id": "five_hour", "usedPercent": 42.0, "resetsAt": "2026-11-24T16:00:00Z" }
                ]
            }
        })
        .to_string(),
    )
    .unwrap();
    let mut mixed = srv.make_daemon(
        &home,
        ag_cfg.clone(),
        UsageSource::ClaudeCode {
            url: format!("http://{}/unused", srv.addr),
            credentials: crate::usage::Credentials::File(dir.path().join("missing-creds")),
            snapshots: vec![claude_cache],
        },
    );
    mixed.usage_polled = Some(now);
    mixed.refresh_usage(now).await;
    let reqs = srv.requests.lock().unwrap().clone();
    assert!(
        reqs.contains(&("PUT".to_owned(), "/v1/usage/anthropic/default".to_owned())),
        "ClaudeCode source must upload to anthropic/default: {reqs:?}"
    );
    assert!(
        !reqs.contains(&("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned())),
        "ClaudeCode source must NEVER upload to antigravity/default: {reqs:?}"
    );

    // 3. 404 on /v1/usage/antigravity/default downgrades to legacy PUT /v1/usage and
    //    caches usage_buckets_unsupported = true.
    srv.requests.lock().unwrap().clear();
    srv.responses
        .lock()
        .unwrap()
        .remove(&("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned()));
    srv.responses.lock().unwrap().insert(
        ("PUT".to_owned(), "/v1/usage".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "five_hour": { "percent": 10.0, "resets_at": "2026-11-24T15:00:00Z" },
                "seven_day": { "percent": 20.0, "resets_at": "2026-11-27T12:00:00Z" },
                "read_at": "2026-11-24T11:59:30Z",
                "device": "test-mac"
            }),
        ),
    );
    let mut legacy_srv = srv.make_daemon(
        &home,
        ag_cfg,
        UsageSource::Antigravity {
            cli_bin: None,
            snapshots: vec![antigravity_cache],
        },
    );
    legacy_srv.refresh_usage(now).await;
    assert!(legacy_srv.usage_buckets_unsupported);
    let reqs = srv.requests.lock().unwrap().clone();
    assert!(
        reqs.contains(&("PUT".to_owned(), "/v1/usage".to_owned())),
        "404 on bucket endpoint must fall back to legacy PUT /v1/usage: {reqs:?}"
    );
}

#[tokio::test]
async fn antigravity_uploads_ten_minute_old_snapshot_even_when_near_line() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-24T12:00:00Z".parse().unwrap();
    let antigravity_cache = dir.path().join("antigravity.json");

    let ag_cfg = Config {
        thread_model: Some(crate::config::ThreadModel {
            provider: "antigravity".to_owned(),
            model: "gemini-4-neon".to_owned(),
            options: BTreeMap::new(),
        }),
        ..Config::default()
    };
    let mut daemon = srv.make_daemon(
        &home,
        ag_cfg,
        UsageSource::Antigravity {
            cli_bin: None,
            snapshots: vec![antigravity_cache.clone()],
        },
    );
    // Seed a fresh known Antigravity reading that is near the daily pace line (within 2 pts),
    // so `usage_poll_every(now) == USAGE_POLL_NEAR` (1m).
    daemon.usage = Some(Usage {
        five_hour: Some(board_proto::UsageWindow {
            percent: 10.0,
            resets_at: Some(now + TimeDelta::hours(4)),
        }),
        seven_day: Some(board_proto::UsageWindow {
            percent: 14.5,
            resets_at: Some(now + TimeDelta::days(5)),
        }),
        read_at: now - TimeDelta::minutes(15),
        device: "test-mac".parse().unwrap(),
        pace: Some(board_proto::UsagePace {
            reserve: 4.0,
            day_start: now - TimeDelta::hours(2),
            anchor: 0.0,
            line: 16.0,
            projected: 15.0,
            hard_since: None,
        }),
        reserve_until: None,
        reserve_prev: None,
    });
    assert_eq!(daemon.usage_poll_every(now), USAGE_POLL_NEAR);

    // Write a newer snapshot dated 10 minutes ago (older than every + slack = 2m,
    // but well within USAGE_FRESH_MINUTES = 30m).
    let ten_min_ago = now - TimeDelta::minutes(10);
    srv.responses.lock().unwrap().insert(
        ("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "provider": "antigravity",
                "account": "default",
                "five_hour": { "percent": 12.0, "resets_at": "2026-11-24T16:00:00Z" },
                "seven_day": { "percent": 32.6, "resets_at": "2026-11-29T12:00:00Z" },
                "read_at": ten_min_ago.to_rfc3339(),
                "device": "test-mac",
                "reserve": 4.0
            }),
        ),
    );
    std::fs::write(
        &antigravity_cache,
        serde_json::json!({
            "driver": "antigravity",
            "instanceId": "antigravity",
            "usageLimits": {
                "checkedAt": ten_min_ago.to_rfc3339(),
                "credentialFingerprint": "fp-test",
                "windows": [
                    { "id": "gemini-5h", "kind": "session", "usedPercent": 12.0, "resetsAt": "2026-11-24T16:00:00Z" },
                    { "id": "gemini-weekly", "kind": "weekly", "usedPercent": 32.6, "resetsAt": "2026-11-29T12:00:00Z" }
                ]
            }
        })
        .to_string(),
    )
    .unwrap();

    daemon.refresh_usage(now).await;
    let reqs = srv.requests.lock().unwrap().clone();
    assert!(
        reqs.contains(&("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned())),
        "10-minute-old Antigravity snapshot must upload even when near_line (every=1m): {reqs:?}"
    );
    assert_eq!(
        daemon.usage.as_ref().unwrap().seven_day.unwrap().percent,
        32.6
    );

    // A snapshot older than USAGE_FRESH_MINUTES (31m) must NOT be uploaded.
    srv.requests.lock().unwrap().clear();
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/usage/buckets".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    let too_old = now + TimeDelta::minutes(35);
    std::fs::write(
        &antigravity_cache,
        serde_json::json!({
            "driver": "antigravity",
            "instanceId": "antigravity",
            "usageLimits": {
                "checkedAt": (too_old - TimeDelta::minutes(board_proto::USAGE_FRESH_MINUTES + 1)).to_rfc3339(),
                "credentialFingerprint": "fp-test",
                "windows": [
                    { "id": "gemini-5h", "kind": "session", "usedPercent": 15.0, "resetsAt": "2026-11-24T16:00:00Z" },
                    { "id": "gemini-weekly", "kind": "weekly", "usedPercent": 35.0, "resetsAt": "2026-11-29T12:00:00Z" }
                ]
            }
        })
        .to_string(),
    )
    .unwrap();
    daemon.refresh_usage(too_old).await;
    let reqs = srv.requests.lock().unwrap().clone();
    assert!(
        !reqs.contains(&("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned())),
        "snapshot older than USAGE_FRESH_MINUTES must not upload: {reqs:?}"
    );
}

#[tokio::test]
async fn usage_poll_every_accelerates_after_pace_day_rollover_until_reset_or_refusal() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let mut daemon = srv.make_daemon(&home, Config::default(), UsageSource::Server);

    let day_start: Timestamp = "2026-11-26T07:04:00Z".parse().unwrap();
    let next_day = day_start + TimeDelta::hours(24);
    let resets_at = day_start + TimeDelta::days(7);
    let read_at = next_day - TimeDelta::minutes(2);

    // Reading is above the day's line (not near) taken 2m before next_day.
    daemon.usage = Some(Usage {
        five_hour: Some(board_proto::UsageWindow {
            percent: 2.0,
            resets_at: Some(read_at + TimeDelta::hours(3)),
        }),
        seven_day: Some(board_proto::UsageWindow {
            percent: 23.4,
            resets_at: Some(resets_at),
        }),
        read_at,
        device: "test-mac".parse().unwrap(),
        pace: Some(board_proto::UsagePace {
            reserve: 5.0,
            day_start,
            anchor: 0.4,
            line: 13.9,
            projected: 23.4,
            hard_since: None,
        }),
        reserve_until: None,
        reserve_prev: None,
    });

    // Before next_day (past line, not near): normal 5m cadence.
    assert_eq!(daemon.usage_poll_every(read_at), USAGE_POLL_EVERY);

    // 1m past next_day (reading still fresh, week not reset): accelerates to 1m to anchor new day.
    let after_boundary = next_day + TimeDelta::minutes(1);
    assert_eq!(daemon.usage_poll_every(after_boundary), USAGE_POLL_NEAR);

    // After a recent 429 refusal: stays at 5m.
    daemon.usage_refused = Some(after_boundary - TimeDelta::minutes(5));
    assert_eq!(daemon.usage_poll_every(after_boundary), USAGE_POLL_EVERY);
    daemon.usage_refused = None;

    // Past weekly reset (even on a fresh reading): stays at 5m.
    daemon
        .usage
        .as_mut()
        .unwrap()
        .seven_day
        .as_mut()
        .unwrap()
        .resets_at = Some(after_boundary);
    assert_eq!(daemon.usage_poll_every(after_boundary), USAGE_POLL_EVERY);
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_cli_polls_on_cadence_and_dedupes_fresh_server_readings() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-11-26T07:40:00Z".parse().unwrap();
    let counter_file = dir.path().join("calls.txt");
    let fake_bin = dir.path().join("antigravity");
    crate::test_script::write_script(
        &fake_bin,
        &format!(
            r#"#!/bin/sh
set -eu
printf 'call\n' >> '{}'
printf '%s\n' '{{"status":"SUCCESS","command":{{"name":"usage","data":{{"groups":[{{"buckets":[{{"id":"gemini-5h","remaining_fraction":0.9,"reset_time":"2026-11-26T12:00:00Z"}},{{"id":"gemini-weekly","remaining_fraction":0.95,"reset_time":"2026-12-03T07:00:00Z"}}]}}]}}}}}}'
"#,
            counter_file.display()
        ),
    );

    srv.responses.lock().unwrap().insert(
        ("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "provider": "antigravity",
                "account": "default",
                "five_hour": { "percent": 10.0, "resets_at": "2026-11-26T12:00:00Z" },
                "seven_day": { "percent": 5.0, "resets_at": "2026-12-03T07:00:00Z" },
                "read_at": now.to_rfc3339(),
                "device": "test-mac",
                "reserve": 5.0
            }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/usage/buckets".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!([{
                "provider": "antigravity",
                "account": "default",
                "five_hour": { "percent": 10.0, "resets_at": "2026-11-26T12:00:00Z" },
                "seven_day": { "percent": 5.0, "resets_at": "2026-12-03T07:00:00Z" },
                "read_at": now.to_rfc3339(),
                "device": "other-mac",
                "reserve": 5.0
            }]),
        ),
    );

    let ag_cfg = Config {
        thread_model: Some(crate::config::ThreadModel {
            provider: "antigravity".to_owned(),
            model: "gemini-4-neon".to_owned(),
            options: BTreeMap::new(),
        }),
        ..Config::default()
    };
    let mut daemon = srv.make_daemon(
        &home,
        ag_cfg,
        UsageSource::Antigravity {
            cli_bin: Some(fake_bin),
            snapshots: Vec::new(),
        },
    );

    // 1. First refresh invokes the official CLI and uploads to antigravity/default.
    daemon.refresh_usage(now).await;
    assert_eq!(
        std::fs::read_to_string(&counter_file)
            .unwrap()
            .lines()
            .count(),
        1
    );
    assert!(
        srv.requests
            .lock()
            .unwrap()
            .contains(&("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned()))
    );
    assert_eq!(
        daemon.usage.as_ref().unwrap().seven_day.unwrap().percent,
        5.0
    );

    // 2. Two minutes later (< USAGE_POLL_EVERY = 5m), even if usage_polled were cleared,
    //    the fresh known reading from the server prevents a redundant CLI call.
    daemon.usage_polled = None;
    daemon.refresh_usage(now + TimeDelta::minutes(2)).await;
    assert_eq!(
        std::fs::read_to_string(&counter_file)
            .unwrap()
            .lines()
            .count(),
        1
    );

    // 3. Six minutes later (>= USAGE_POLL_EVERY = 5m), the CLI is invoked again.
    daemon.refresh_usage(now + TimeDelta::minutes(6)).await;
    assert_eq!(
        std::fs::read_to_string(&counter_file)
            .unwrap()
            .lines()
            .count(),
        2
    );

    // 4. A CLI failure sets a USAGE_POLL_EVERY backoff so the next reconcile does not hammer it.
    let fail_counter = dir.path().join("fail-calls.txt");
    let failing_bin = dir.path().join("antigravity-fail");
    crate::test_script::write_script(
        &failing_bin,
        &format!(
            "#!/bin/sh\nprintf 'call\\n' >> '{}'\necho 'transient error' >&2\nexit 1\n",
            fail_counter.display()
        ),
    );
    daemon.usage_source = UsageSource::Antigravity {
        cli_bin: Some(failing_bin),
        snapshots: Vec::new(),
    };
    daemon.usage = None;
    daemon.usage_polled = None;
    daemon.usage_retry_at = None;
    let t_fail = now + TimeDelta::minutes(12);
    daemon.refresh_usage(t_fail).await;
    assert_eq!(daemon.usage_retry_at, Some(t_fail + USAGE_POLL_EVERY));
    assert_eq!(
        std::fs::read_to_string(&fail_counter)
            .unwrap()
            .lines()
            .count(),
        1
    );
    // 1 minute later (still inside backoff): must not re-invoke CLI.
    daemon.refresh_usage(t_fail + TimeDelta::minutes(1)).await;
    assert_eq!(
        std::fs::read_to_string(&fail_counter)
            .unwrap()
            .lines()
            .count(),
        1
    );
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_usage_cli_timeouts_and_auth_failures_back_off_exponentially() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let t0: Timestamp = "2026-11-27T11:51:00Z".parse().unwrap();

    srv.responses.lock().unwrap().insert(
        ("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "provider": "antigravity",
                "account": "default",
                "five_hour": { "percent": 15.0, "resets_at": "2026-11-27T16:00:00Z" },
                "seven_day": { "percent": 8.0, "resets_at": "2026-12-04T07:00:00Z" },
                "read_at": (t0 + TimeDelta::minutes(70)).to_rfc3339(),
                "device": "test-dev",
                "reserve": 5.0
            }),
        ),
    );

    let hang_counter = dir.path().join("hang-calls.txt");
    let hang_bin = dir.path().join("antigravity-hang");
    crate::test_script::write_script(
        &hang_bin,
        &format!(
            "#!/bin/sh\nprintf 'call\\n' >> '{}'\nsleep 30\n",
            hang_counter.display()
        ),
    );

    let ag_cfg = Config {
        thread_model: Some(crate::config::ThreadModel {
            provider: "antigravity".to_owned(),
            model: "gemini-4-neon".to_owned(),
            options: BTreeMap::new(),
        }),
        ..Config::default()
    };
    let mut daemon = srv.make_daemon(
        &home,
        ag_cfg,
        UsageSource::Antigravity {
            cli_bin: Some(hang_bin),
            snapshots: Vec::new(),
        },
    );
    // Give `/bin/sh` ample headroom to append to `hang-calls.txt` before the timeout
    // kills the child under parallel `cargo test --workspace` CPU load.
    daemon.antigravity_cli_timeout = Duration::from_secs(2);

    let count_calls = |path: &Path| {
        std::fs::read_to_string(path)
            .map(|s| s.lines().count())
            .unwrap_or(0)
    };

    // 1. First timeout backs off for 5m (attempt 1) and writes a Trail Rule entry.
    daemon.refresh_usage(t0).await;
    assert_eq!(count_calls(&hang_counter), 1);
    assert_eq!(daemon.usage_retry_at, Some(t0 + TimeDelta::minutes(5)));
    let trail_path = home.state_dir().join("daemon-drops.jsonl");
    let trail_text = std::fs::read_to_string(&trail_path).unwrap();
    assert!(
        trail_text.contains("antigravity_usage_backoff"),
        "expected antigravity_usage_backoff trail record: {trail_text}"
    );
    assert!(
        trail_text.contains("timed out"),
        "expected timeout cause in trail record: {trail_text}"
    );

    // 2. Subsequent ticks during the 5m backoff do NOT spawn the hanging CLI.
    let started = std::time::Instant::now();
    daemon.refresh_usage(t0 + TimeDelta::minutes(1)).await;
    daemon.refresh_usage(t0 + TimeDelta::minutes(4)).await;
    assert_eq!(count_calls(&hang_counter), 1);
    assert!(
        started.elapsed() < daemon.antigravity_cli_timeout / 2,
        "backed-off ticks should skip the hanging CLI, took {:?}",
        started.elapsed()
    );

    // 3. Consecutive timeouts scale exponentially: 10m -> 20m -> 30m (capped).
    let t1 = t0 + TimeDelta::minutes(5);
    daemon.refresh_usage(t1).await;
    assert_eq!(count_calls(&hang_counter), 2);
    assert_eq!(daemon.usage_retry_at, Some(t1 + TimeDelta::minutes(10)));
    daemon.refresh_usage(t1 + TimeDelta::minutes(6)).await;
    assert_eq!(count_calls(&hang_counter), 2);

    let t2 = t1 + TimeDelta::minutes(10);
    daemon.refresh_usage(t2).await;
    assert_eq!(count_calls(&hang_counter), 3);
    assert_eq!(daemon.usage_retry_at, Some(t2 + TimeDelta::minutes(20)));

    let t3 = t2 + TimeDelta::minutes(20);
    daemon.refresh_usage(t3).await;
    assert_eq!(count_calls(&hang_counter), 4);
    assert_eq!(
        daemon.usage_retry_at,
        Some(t3 + ANTIGRAVITY_USAGE_BACKOFF_MAX)
    );

    // 4. Interactive OAuth hang (`consumerOAuth: starting OAuth flow`) aborts immediately
    //    (even with a long timeout) and backs off exponentially instead of burning 20s.
    let interactive_login_counter = dir.path().join("oauth-calls.txt");
    let interactive_login_bin = dir.path().join("antigravity-oauth");
    crate::test_script::write_script(
        &interactive_login_bin,
        &format!(
            "#!/bin/sh\nprintf 'call\\n' >> '{}'\necho 'consumerOAuth: starting OAuth flow' >&2\nsleep 30\n",
            interactive_login_counter.display()
        ),
    );

    daemon.usage_source = UsageSource::Antigravity {
        cli_bin: Some(interactive_login_bin),
        snapshots: Vec::new(),
    };
    daemon.antigravity_cli_timeout = Duration::from_secs(10);
    daemon.antigravity_usage_failures = 0;
    daemon.usage_polled = None;
    daemon.usage_retry_at = None;

    let t_oauth = t0 + TimeDelta::minutes(65);
    let started = std::time::Instant::now();
    daemon.refresh_usage(t_oauth).await;
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(count_calls(&interactive_login_counter), 1);
    assert_eq!(daemon.usage_retry_at, Some(t_oauth + TimeDelta::minutes(5)));

    // Still backed off at +2m.
    daemon.refresh_usage(t_oauth + TimeDelta::minutes(2)).await;
    assert_eq!(count_calls(&interactive_login_counter), 1);

    // While `acp` is in `runner_auth_backoffs`, usage CLI is skipped even past `usage_retry_at`.
    let board_slug: BoardSlug = "factory".parse().unwrap();
    let _ = daemon.record_runner_auth_backoff(
        &board_slug,
        None,
        None,
        "acp",
        "-32000: Authentication required",
        t_oauth + TimeDelta::minutes(5),
    );
    daemon.refresh_usage(t_oauth + TimeDelta::minutes(5)).await;
    assert_eq!(
        count_calls(&interactive_login_counter),
        1,
        "usage probe must skip while acp runner auth backoff is active"
    );

    // 5. Once auth recovers and a healthy reading returns, failure counter resets to 0.
    let ok_bin = dir.path().join("antigravity-ok");
    crate::test_script::write_script(
        &ok_bin,
        "#!/bin/sh\nprintf '%s\\n' '{\"status\":\"SUCCESS\",\"command\":{\"name\":\"usage\",\"data\":{\"groups\":[{\"buckets\":[{\"id\":\"gemini-5h\",\"remaining_fraction\":0.85,\"reset_time\":\"2026-11-27T16:00:00Z\"},{\"id\":\"gemini-weekly\",\"remaining_fraction\":0.92,\"reset_time\":\"2026-12-04T07:00:00Z\"}]}]}}}'\n",
    );
    daemon.usage_source = UsageSource::Antigravity {
        cli_bin: Some(ok_bin),
        snapshots: Vec::new(),
    };
    daemon.clear_runner_auth_backoff("acp");
    daemon.refresh_usage(t0 + TimeDelta::minutes(70)).await;
    assert_eq!(daemon.antigravity_usage_failures, 0);
    assert_eq!(daemon.usage_retry_at, None);
    assert!((daemon.usage.as_ref().unwrap().five_hour.unwrap().percent - 15.0).abs() < 1e-6);
}

#[cfg(unix)]
#[tokio::test]
async fn refresh_usage_skips_antigravity_cli_probes_while_device_is_draining() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let t0: Timestamp = "2026-12-27T18:00:00Z".parse().unwrap();

    let counter_file = dir.path().join("agy-calls.txt");
    let fake_bin = dir.path().join("agy");
    crate::test_script::write_script(
        &fake_bin,
        &format!(
            r#"#!/bin/sh
set -eu
printf 'call\n' >> '{}'
printf '%s\n' '{{"status":"SUCCESS","command":{{"name":"usage","data":{{"groups":[{{"buckets":[{{"id":"gemini-5h","remaining_fraction":0.8,"reset_time":"2026-12-27T22:00:00Z"}},{{"id":"gemini-weekly","remaining_fraction":0.9,"reset_time":"2027-01-03T18:00:00Z"}}]}}]}}}}}}'
"#,
            counter_file.display()
        ),
    );
    let count_calls = |path: &Path| {
        std::fs::read_to_string(path)
            .map(|s| s.lines().count())
            .unwrap_or(0)
    };

    let heartbeat_entry = |drain: bool| {
        serde_json::json!({
            "name": "test-mac",
            "online": true,
            "status": "online",
            "last_seen": t0.to_rfc3339(),
            "role": "worker",
            "drain": drain,
        })
    };
    srv.responses.lock().unwrap().insert(
        (
            "PUT".to_owned(),
            "/v1/devices/test-mac/heartbeat".to_owned(),
        ),
        (StatusCode::OK, heartbeat_entry(true)),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/usage/buckets".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!([{
                "provider": "antigravity",
                "account": "default",
                "five_hour": { "percent": 33.0, "resets_at": "2026-12-27T22:00:00Z" },
                "seven_day": { "percent": 12.0, "resets_at": "2027-01-03T18:00:00Z" },
                "read_at": (t0 - TimeDelta::minutes(10)).to_rfc3339(),
                "device": "peer-mac",
                "reserve": 5.0
            }]),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("PUT".to_owned(), "/v1/usage/antigravity/default".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "provider": "antigravity",
                "account": "default",
                "five_hour": { "percent": 20.0, "resets_at": "2026-12-27T22:00:00Z" },
                "seven_day": { "percent": 10.0, "resets_at": "2027-01-03T18:00:00Z" },
                "read_at": (t0 + TimeDelta::minutes(10)).to_rfc3339(),
                "device": "test-mac",
                "reserve": 5.0
            }),
        ),
    );

    let ag_cfg = Config {
        thread_model: Some(crate::config::ThreadModel {
            provider: "antigravity".to_owned(),
            model: "gemini-4-neon".to_owned(),
            options: BTreeMap::new(),
        }),
        ..Config::default()
    };
    let mut daemon = srv.make_daemon_with_t3(
        &home,
        ag_cfg,
        UsageSource::Antigravity {
            cli_bin: Some(fake_bin),
            snapshots: Vec::new(),
        },
        NoopT3,
    );

    // 1. Heartbeat surfaces `drain: true`; refresh_usage skips local CLI probing while still
    //    reading server usage buckets from peer devices.
    assert!(daemon.send_heartbeat(t0).await.unwrap());
    assert!(daemon.server_device_draining);
    daemon.refresh_usage(t0).await;
    assert_eq!(
        count_calls(&counter_file),
        0,
        "local agy CLI must not be invoked while device is draining"
    );
    assert_eq!(
        daemon.usage.as_ref().unwrap().five_hour.unwrap().percent,
        33.0,
        "drained device should still pull server-reported usage buckets"
    );

    // 2. Heartbeat clears `drain: false`; next due refresh_usage resumes local CLI probing.
    srv.responses.lock().unwrap().insert(
        (
            "PUT".to_owned(),
            "/v1/devices/test-mac/heartbeat".to_owned(),
        ),
        (StatusCode::OK, heartbeat_entry(false)),
    );
    assert!(
        daemon
            .send_heartbeat(t0 + TimeDelta::minutes(1))
            .await
            .unwrap()
    );
    assert!(!daemon.server_device_draining);
    daemon.refresh_usage(t0 + TimeDelta::minutes(10)).await;
    assert_eq!(
        count_calls(&counter_file),
        1,
        "local agy CLI should resume once device is no longer draining"
    );
    assert_eq!(
        daemon.usage.as_ref().unwrap().five_hour.unwrap().percent,
        20.0
    );

    // 3. `device_updated` SSE event for another device does not flip this device's drain flag,
    //    while `device_updated` for this device toggles it immediately.
    let other_dev_event = Event {
        seq: 1,
        at: t0 + TimeDelta::minutes(11),
        board: None,
        actor: "admin".to_owned(),
        event_type: EventType::DeviceUpdated,
        task: None,
        payload: serde_json::json!({
            "device": "other-mac",
            "fields": ["drain"],
            "drain": true,
        }),
    };
    daemon
        .on_event(&other_dev_event, t0 + TimeDelta::minutes(11))
        .await
        .unwrap();
    assert!(!daemon.server_device_draining);

    let self_drain_event = Event {
        seq: 2,
        at: t0 + TimeDelta::minutes(12),
        board: None,
        actor: "admin".to_owned(),
        event_type: EventType::DeviceUpdated,
        task: None,
        payload: serde_json::json!({
            "device": "test-mac",
            "fields": ["drain"],
            "drain": true,
        }),
    };
    daemon
        .on_event(&self_drain_event, t0 + TimeDelta::minutes(12))
        .await
        .unwrap();
    assert!(daemon.server_device_draining);
    daemon.refresh_usage(t0 + TimeDelta::minutes(20)).await;
    assert_eq!(
        count_calls(&counter_file),
        1,
        "local agy CLI must skip after device_updated sets drain=true"
    );

    let self_undrain_event = Event {
        seq: 3,
        at: t0 + TimeDelta::minutes(21),
        board: None,
        actor: "admin".to_owned(),
        event_type: EventType::DeviceUpdated,
        task: None,
        payload: serde_json::json!({
            "device": "test-mac",
            "fields": ["drain"],
            "drain": false,
        }),
    };
    daemon
        .on_event(&self_undrain_event, t0 + TimeDelta::minutes(21))
        .await
        .unwrap();
    assert!(!daemon.server_device_draining);

    // 4. `POST /v1/dispatch/claim` returning `holds_summary: [{ reason: "drain" }]` also marks
    //    this device draining and skips subsequent CLI probes until cleared.
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "claimed": [],
                "holds_summary": [{
                    "reason": "drain",
                    "count": 1,
                    "detail": "device test-mac is draining"
                }]
            }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/devices/test-mac/wakes".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    daemon.set_dispatch_claim_supported(true);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    assert!(
        daemon
            .reconcile_pull(&[], t0 + TimeDelta::minutes(22), deadline)
            .await
            .unwrap()
    );
    assert!(daemon.server_device_draining);
    daemon.refresh_usage(t0 + TimeDelta::minutes(30)).await;
    assert_eq!(
        count_calls(&counter_file),
        1,
        "local agy CLI must skip after dispatch/claim reports drain hold"
    );

    // Clearing the drain hold on a subsequent claim clears `server_device_draining`.
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "claimed": [],
                "holds_summary": []
            }),
        ),
    );
    assert!(
        daemon
            .reconcile_pull(&[], t0 + TimeDelta::minutes(31), deadline)
            .await
            .unwrap()
    );
    assert!(!daemon.server_device_draining);

    // 5. Local self-restart drain also skips local agy CLI probes.
    daemon.self_restart_drain_started_at = Some(t0 + TimeDelta::minutes(35));
    daemon.refresh_usage(t0 + TimeDelta::minutes(40)).await;
    assert_eq!(
        count_calls(&counter_file),
        1,
        "local agy CLI must skip during local self-restart drain"
    );
    daemon.self_restart_drain_started_at = None;

    // Once undrained, probing resumes.
    daemon.refresh_usage(t0 + TimeDelta::minutes(41)).await;
    assert_eq!(
        count_calls(&counter_file),
        2,
        "local agy CLI should run again once all drains clear"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn follow_learns_server_drain_from_initial_heartbeat_before_first_usage_probe() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let t0: Timestamp = "2026-12-27T18:10:00Z".parse().unwrap();

    let counter_file = dir.path().join("agy-startup-calls.txt");
    let fake_bin = dir.path().join("agy");
    crate::test_script::write_script(
        &fake_bin,
        &format!(
            "#!/bin/sh\nprintf 'call\\n' >> '{}'\nexit 1\n",
            counter_file.display()
        ),
    );

    srv.responses.lock().unwrap().insert(
        (
            "PUT".to_owned(),
            "/v1/devices/test-mac/heartbeat".to_owned(),
        ),
        (
            StatusCode::OK,
            serde_json::json!({
                "name": "test-mac",
                "online": true,
                "status": "online",
                "last_seen": t0.to_rfc3339(),
                "role": "worker",
                "drain": true,
            }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/boards".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/usage/buckets".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/dispatch/claim".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "claimed": [],
                "holds_summary": [{
                    "reason": "drain",
                    "count": 1,
                    "detail": "device test-mac is draining"
                }]
            }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/devices/test-mac/wakes".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );

    let ag_cfg = Config {
        thread_model: Some(crate::config::ThreadModel {
            provider: "antigravity".to_owned(),
            model: "gemini-4-neon".to_owned(),
            options: BTreeMap::new(),
        }),
        ..Config::default()
    };
    let mut daemon = srv.make_daemon_with_t3(
        &home,
        ag_cfg,
        UsageSource::Antigravity {
            cli_bin: Some(fake_bin),
            snapshots: Vec::new(),
        },
        NoopT3,
    );
    daemon.set_dispatch_claim_supported(true);
    daemon.timing = Timing {
        reconcile_every: Duration::from_secs(60),
        local_interactive_sync_every: Duration::from_secs(60),
        flush_every: Duration::from_secs(60),
        heartbeat_every: Duration::from_secs(60),
        reconnect_first: Duration::from_secs(60),
        stop_budget: Duration::from_millis(200),
        ..Timing::default()
    };

    let (stopper, mut shutdown) = Shutdown::manual();
    let follow_fut = daemon.follow(&mut shutdown);
    let requests = Arc::clone(&srv.requests);
    let driver_fut = async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if requests
                .lock()
                .unwrap()
                .contains(&("GET".to_owned(), "/v1/usage/buckets".to_owned()))
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for initial follow reconcile: {:?}",
                requests.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stopper.stop();
    };
    let (follow_res, ()) = tokio::join!(follow_fut, driver_fut);
    follow_res.unwrap();

    let reqs = srv.requests.lock().unwrap().clone();
    let hb_pos = reqs
        .iter()
        .position(|r| {
            r == &(
                "PUT".to_owned(),
                "/v1/devices/test-mac/heartbeat".to_owned(),
            )
        })
        .expect("initial heartbeat must run");
    let boards_pos = reqs
        .iter()
        .position(|r| r == &("GET".to_owned(), "/v1/boards".to_owned()))
        .expect("initial reconcile must run");
    assert!(
        hb_pos < boards_pos,
        "initial heartbeat must run before initial reconcile so drain=true is known first: {reqs:?}"
    );
    assert!(
        !counter_file.exists(),
        "already-drained device must not invoke local agy CLI on startup reconcile"
    );
}
