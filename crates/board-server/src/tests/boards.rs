use chrono::TimeDelta;
use serde_json::{Value, json};

use super::{T, check, coordinator_ttl};

#[tokio::test]
async fn boards_are_created_updated_and_counted() {
    let t = T::new();
    let board = t
        .ok("POST", "/v1/boards", None, Some(json!({
            "slug": "factory", "title": "Factory", "repos": ["https://github.com/Example/App.git"],
        })))
        .await;
    assert_eq!(board["repos"], json!(["github.com/example/app"]));
    assert_eq!(board["status"], "active");
    let (s, _) = t
        .call(
            "POST",
            "/v1/boards",
            None,
            Some(json!({ "slug": "factory", "title": "Again" })),
        )
        .await;
    assert_eq!(s.as_u16(), 400);
    let updated = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "autopilot": true, "goal": "ship" })),
        )
        .await;
    assert_eq!(
        (updated["autopilot"].as_bool(), updated["goal"].as_str()),
        (Some(true), Some("ship"))
    );
    let (s, _) = t.call("GET", "/v1/boards/missing", None, None).await;
    assert_eq!(s.as_u16(), 404);

    t.register("t3:alpha", None, None).await;
    let joined = t
        .ok(
            "POST",
            "/v1/boards/factory/join",
            Some("t3:alpha"),
            Some(json!({ "agent": "t3:alpha" })),
        )
        .await;
    assert_eq!(joined["slug"], "factory");
    let task = t.task("t3:alpha", "factory", "Auto by default").await;
    assert_eq!(t.get_task(&task).await["auto"], true);
    t.ok(
        "POST",
        "/v1/asks",
        Some("t3:alpha"),
        Some(json!({
            "agent": "t3:alpha", "board": "factory", "kind": "decision", "question": "Ship?",
        })),
    )
    .await;
    let list = t.ok("GET", "/v1/boards", None, None).await;
    assert_eq!(list[0]["counts"]["open"], 1);
    assert_eq!(list[0]["open_asks"], 1);
}

#[tokio::test]
async fn one_device_holds_the_coordinator_lease() {
    let t = T::new();
    let laptop = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "laptop" })),
        )
        .await
        .1["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let as_laptop = |method: &'static str, body: Option<serde_json::Value>| {
        let bearer = format!("Bearer {laptop}");
        let t = &t;
        async move {
            t.send(
                method,
                "/v1/boards/auto/coordinator",
                &[("authorization", bearer.as_str())],
                body,
            )
            .await
        }
    };
    t.board("auto", &[]).await;
    let (s, v) = t
        .call(
            "POST",
            "/v1/boards/auto/coordinator",
            None,
            Some(json!({ "device": "mac" })),
        )
        .await;
    assert_eq!(s.as_u16(), 400, "not on autopilot: {v}");
    t.ok(
        "PATCH",
        "/v1/boards/auto",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;

    let (s, v) = t
        .call(
            "POST",
            "/v1/boards/auto/coordinator",
            None,
            Some(json!({ "device": "laptop" })),
        )
        .await;
    assert_eq!(s.as_u16(), 403, "a device claims as itself: {v}");
    let board = t
        .ok(
            "POST",
            "/v1/boards/auto/coordinator",
            None,
            Some(json!({ "device": "mac" })),
        )
        .await;
    assert_eq!(board["coordinator"], json!(null));
    let (s, v) = as_laptop("POST", Some(json!({ "device": "laptop" }))).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused"))
    );
    let (s, _) = as_laptop("DELETE", None).await;
    assert_eq!(s.as_u16(), 403);

    t.register("t3:coord", None, None).await;
    let board = t
        .ok(
            "POST",
            "/v1/boards/auto/coordinator",
            Some("t3:coord"),
            Some(json!({
                "device": "mac", "agent": "t3:coord",
            })),
        )
        .await;
    assert_eq!(board["coordinator"], "t3:coord");
    // Each step is inside the lease, two are past an unrenewed one.
    let step = TimeDelta::seconds(coordinator_ttl().num_seconds() * 2 / 3);
    // Renewal without an agent keeps the coordinator.
    t.advance(step);
    let board = t
        .ok(
            "POST",
            "/v1/boards/auto/coordinator",
            None,
            Some(json!({ "device": "mac" })),
        )
        .await;
    assert_eq!(board["coordinator"], "t3:coord");
    // The coordinator's heartbeat renews the lease too.
    t.advance(step);
    t.ok(
        "POST",
        "/v1/agents/t3:coord/state",
        Some("t3:coord"),
        Some(json!({ "state": "running" })),
    )
    .await;
    t.advance(coordinator_ttl() - TimeDelta::minutes(1));
    let (s, _) = as_laptop("POST", Some(json!({ "device": "laptop" }))).await;
    assert_eq!(s.as_u16(), 409, "renewed by the heartbeat");
    t.advance(TimeDelta::minutes(2));
    assert_eq!(
        t.ok("GET", "/v1/boards/auto", None, None).await["coordinator"],
        json!(null)
    );
    let (s, v) = as_laptop("POST", Some(json!({ "device": "laptop" }))).await;
    assert_eq!(s.as_u16(), 200, "expired lease: {v}");
    let (s, v) = as_laptop("DELETE", None).await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let page = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let released = page["events"].as_array().unwrap().last().unwrap();
    assert_eq!(released["type"], "board_updated");
    assert_eq!(released["payload"]["coordinator"], json!(null));
    assert_eq!(
        released["payload"]["device"], "laptop",
        "names the releasing device"
    );
}

#[tokio::test]
async fn stats_count_the_feedback_signals() {
    let t = T::new();
    let a = "t3:alpha";
    t.register(a, None, None).await;
    t.board("factory", &[]).await;
    let id = t.task(a, "factory", "Measured").await;
    assert!(t.claim(a, &id).await.0.is_success());
    t.advance(TimeDelta::minutes(30));
    assert!(
        t.done(a, &id, json!([{ "kind": "commit", "value": "abc1234" }]))
            .await
            .0
            .is_success()
    );
    let other = t.task(a, "factory", "Checked").await;
    assert!(t.claim(a, &other).await.0.is_success());
    t.advance(TimeDelta::minutes(10));
    assert!(t.done(a, &other, check(0)).await.0.is_success());
    let ask = t
        .ok("POST", "/v1/asks", Some(a), Some(json!({
            "agent": a, "board": "factory", "kind": "action", "question": "Log in to the registry",
        })))
        .await;
    t.advance(TimeDelta::minutes(4));
    t.as_user(
        "POST",
        &format!("/v1/asks/{}/answer", ask["id"]),
        Some(json!({ "answer": "done" })),
    )
    .await;
    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(stats["tasks_created"], 2);
    assert_eq!(stats["tasks_done"], 2);
    assert_eq!(stats["done_without_check_evidence"], 1);
    assert_eq!(stats["doing_minutes_median"], 20.0);
    assert_eq!(stats["asks_created"], 1);
    assert_eq!(stats["asks_answered"], 1);
    assert_eq!(stats["ask_answer_minutes_median"], 4.0);
    assert_eq!(stats["done_under_a_minute"], 0);
    // Work done off the board and claimed afterwards shows as a quick done.
    let quick = t.task(a, "factory", "Retro-claimed").await;
    assert!(t.claim(a, &quick).await.0.is_success());
    t.advance(TimeDelta::seconds(20));
    assert!(t.done(a, &quick, check(0)).await.0.is_success());
    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(stats["done_under_a_minute"], 1);
    // Finishing a stale owner's work right after taking it over is not a quick done.
    let stale = t.task(a, "factory", "Left behind").await;
    assert!(t.claim(a, &stale).await.0.is_success());
    t.advance(super::stale_after() + TimeDelta::hours(1));
    let b = "t3:beta";
    t.register(b, None, None).await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{stale}/take"),
        Some(b),
        Some(json!({ "agent": b })),
    )
    .await;
    t.advance(TimeDelta::seconds(20));
    assert!(t.done(b, &stale, check(0)).await.0.is_success());
    // Nor is a feedback item resolved right after its claim: it is routed, not worked.
    t.board("board-feedback", &[]).await;
    let item = t.task(b, "board-feedback", "Hook blocks git fetch").await;
    assert!(t.claim(b, &item).await.0.is_success());
    t.advance(TimeDelta::seconds(20));
    t.ok(
        "POST",
        &format!("/v1/feedback/{item}/resolve"),
        Some(b),
        Some(json!({ "kind": "declined", "reason": "works as intended" })),
    )
    .await;
    let stats = t.ok("GET", "/v1/stats?days=30", None, None).await;
    assert_eq!(stats["done_under_a_minute"], 1, "{stats}");
    let (s, _) = t.call("GET", "/v1/stats?days=0", None, None).await;
    assert_eq!(s.as_u16(), 400);
}

#[tokio::test]
async fn stats_give_each_board_its_wait_throughput_collision_and_limit_numbers() {
    const REPO: &str = "github.com/acme/app";
    let t = T::new();
    let at = |minutes: i64| super::iso(super::start() + TimeDelta::minutes(minutes));
    let (a, b, c) = ("t3:alpha", "t3:beta", "t3:gamma");
    for agent in [a, b, c] {
        t.register(agent, Some(REPO), None).await;
    }
    t.board("factory", &[REPO]).await;
    t.set_parallel_tasks("factory", 2).await;
    // Minute 0: two auto tasks, the second blocked by the first; b and c join the board.
    let first = t
        .task_with(
            a,
            json!({ "board": "factory", "title": "First", "auto": true }),
        )
        .await;
    let second = t
        .task_with(
            a,
            json!({ "board": "factory", "title": "Second", "auto": true, "blockers": [first] }),
        )
        .await;
    let theirs = t.task(b, "factory", "B's").await;
    t.task(c, "factory", "C's").await;

    // Minute 30: the first is claimed after waiting 30 minutes; b's lease overlaps a's and b
    // touches a file a leased.
    t.advance(TimeDelta::minutes(30));
    assert!(t.claim(a, &first).await.0.is_success());
    for (agent, glob, task) in [(a, "src/**", &first), (b, "src/lib.rs", &theirs)] {
        t.ok(
            "POST",
            "/v1/leases",
            Some(agent),
            Some(json!({ "agent": agent, "repo": REPO, "globs": [glob], "task": task })),
        )
        .await;
    }
    t.ok(
        "POST",
        "/v1/touches",
        Some(b),
        Some(json!({ "agent": b, "repo": REPO, "paths": ["src/lib.rs"] })),
    )
    .await;
    // Minutes 50-60 in review, then back to doing: reopened once, and those 10 minutes are
    // not time in doing. Done at minute 70 with a PR: 30 minutes in doing.
    t.advance(TimeDelta::minutes(20));
    assert!(
        t.patch(a, &first, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::minutes(10));
    assert!(
        t.patch(a, &first, json!({ "status": "doing" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::minutes(10));
    let evidence = json!([
        { "kind": "pr", "value": "https://github.com/acme/app/pull/1" },
        { "kind": "check", "value": "cargo test", "exit_code": 0 },
    ]);
    assert!(t.done(a, &first, evidence).await.0.is_success());
    // A task created claimed never waited.
    t.task_with(
        a,
        json!({ "board": "factory", "title": "Mine", "auto": true, "claim": true }),
    )
    .await;

    // Minute 90 b goes idle; minute 100 a pauses for a usage limit while a and c run, and
    // runs again at minute 130: half an hour paused.
    t.advance(TimeDelta::minutes(20));
    let state = |agent: &str, body: serde_json::Value| {
        let path = format!("/v1/agents/{agent}/state");
        let agent = agent.to_owned();
        let t = &t;
        async move { t.ok("POST", &path, Some(&agent), Some(body)).await }
    };
    state(b, json!({ "state": "idle" })).await;
    t.advance(TimeDelta::minutes(10));
    state(a, json!({ "state": "paused", "paused_until": at(160) })).await;
    t.advance(TimeDelta::minutes(30));
    t.register(a, Some(REPO), None).await;

    // Minute 160: the second, ready since its blocker was done at minute 70, is claimed.
    t.advance(TimeDelta::minutes(30));
    assert!(t.claim(b, &second).await.0.is_success());

    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(
        stats["since"],
        at(0),
        "the oldest event, later than 7 days back"
    );
    let boards = stats["boards"].as_array().unwrap();
    assert_eq!(boards.len(), 1, "{stats}");
    let f = &boards[0];
    assert_eq!(f["board"], "factory");
    assert_eq!(f["claims"], 2);
    assert_eq!(f["wait_minutes_median"], 60.0);
    assert_eq!(f["wait_minutes_p90"], 90.0);
    assert_eq!(f["tasks_done"], 1);
    // 160 minutes covered: one task is 9 a day.
    assert_eq!(f["done_per_day"], 9.0);
    assert_eq!(stats["doing_minutes_median"], 30.0);
    assert_eq!(f["doing_minutes_median"], 30.0);
    assert_eq!(f["lease_conflicts"], 2);
    assert_eq!(f["reopened_after_review"], 1);
    assert_eq!(f["pr_links"], 1);
    assert_eq!(f["limit_pauses"], 1);
    assert_eq!(f["limit_pauses_per_day"], 9.0);
    assert_eq!(f["paused_hours"], 0.5);
    assert_eq!(f["peak_running_at_pause"], 2);
}

/// One board's numbers from `GET /v1/stats?days=7`.
async fn board_stats(t: &T, slug: &str) -> Value {
    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    stats["boards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["board"] == slug)
        .unwrap_or_else(|| panic!("no board {slug} in {stats}"))
        .clone()
}

#[tokio::test]
async fn board_waits_count_from_when_the_task_last_became_ready() {
    const REPO: &str = "github.com/acme/app";
    let t = T::new();
    let at = |minutes: i64| super::iso(super::start() + TimeDelta::minutes(minutes));
    let (a, b, c) = ("t3:alpha", "t3:beta", "t3:gamma");
    for slug in ["cleared", "earlier", "created"] {
        t.board(slug, &[REPO]).await;
    }
    for agent in [a, b, c] {
        t.register(agent, Some(REPO), None).await;
    }
    // Minute 0: three auto tasks; the last may start at minute 40, set when it was created.
    let auto = |board: &str| json!({ "board": board, "title": "Work", "auto": true });
    let cleared = t.task_with(a, auto("cleared")).await;
    let earlier = t.task_with(a, auto("earlier")).await;
    let mut body = auto("created");
    body["not_before"] = json!(at(40));
    let created = t.task_with(a, body).await;
    // Minute 5: the first two may not start before minute 200; at minute 10 the first's
    // date is cleared and the second's moved to minute 20.
    t.advance(TimeDelta::minutes(5));
    for task in [&cleared, &earlier] {
        let (s, _) = t.patch(a, task, json!({ "not_before": at(200) })).await;
        assert!(s.is_success());
    }
    t.advance(TimeDelta::minutes(5));
    for (task, not_before) in [(&cleared, json!(null)), (&earlier, json!(at(20)))] {
        let (s, _) = t.patch(a, task, json!({ "not_before": not_before })).await;
        assert!(s.is_success());
    }
    // Minute 30: the first is claimed, ready for 20 minutes.
    t.advance(TimeDelta::minutes(20));
    assert!(t.claim(a, &cleared).await.0.is_success());
    // Minute 45: the second, ready since minute 20, and the third, ready since minute 40
    // though the sweeper has not announced that yet.
    t.advance(TimeDelta::minutes(15));
    assert!(t.claim(b, &earlier).await.0.is_success());
    assert!(t.claim(c, &created).await.0.is_success());

    for (slug, wait) in [("cleared", 20.0), ("earlier", 25.0), ("created", 5.0)] {
        let s = board_stats(&t, slug).await;
        assert_eq!(
            (s["claims"].clone(), s["wait_minutes_median"].clone()),
            (json!(1), json!(wait)),
            "{slug}: {s}"
        );
    }
}

#[tokio::test]
async fn board_lease_conflicts_count_every_lease_on_the_boards_repos() {
    const APP: &str = "github.com/acme/app";
    const SITE: &str = "github.com/acme/site";
    let t = T::new();
    let (a, b) = ("t3:alpha", "t3:beta");
    t.board("app", &[APP]).await;
    t.board("site", &[SITE]).await;
    for agent in [a, b] {
        t.register(agent, Some(APP), None).await;
    }
    t.task(a, "app", "App work").await;
    let site_task = t.task(b, "site", "Site work").await;
    // a leases without a task; b's overlapping lease names a task of the site board, but
    // the conflict is on the app board's repo.
    for (agent, glob, task) in [(a, "src/**", None), (b, "src/lib.rs", Some(&site_task))] {
        t.ok(
            "POST",
            "/v1/leases",
            Some(agent),
            Some(json!({ "agent": agent, "repo": APP, "globs": [glob], "task": task })),
        )
        .await;
    }
    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    let app = stats["boards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["board"] == "app")
        .unwrap();
    let site = stats["boards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["board"] == "site")
        .unwrap();
    assert_eq!(app["lease_conflicts"], 1);
    assert_eq!(app["lease_created_conflicts"], 1);
    assert_eq!(app["file_touch_overlaps"], 0);
    assert_eq!(site["lease_conflicts"], 0);
    assert_eq!(site["lease_created_conflicts"], 0);
    assert_eq!(site["file_touch_overlaps"], 0);
    let bd = &stats["lease_conflict_breakdown"];
    assert_eq!(bd["lease_created_conflicts"], 1, "{bd}");
    assert_eq!(bd["lease_created_events"], 1, "{bd}");
    assert_eq!(bd["lease_created_broad_glob_conflicts"], 0, "{bd}");
    assert_eq!(bd["file_touch_overlaps"], 0, "{bd}");
    assert_eq!(bd["top_globs"][0]["glob"], "src/lib.rs", "{bd}");
    assert_eq!(bd["top_globs"][0]["source"], "lease_created", "{bd}");

    // Now have a peer lease a broad glob over src/lib.rs and touch it: breakdown separates
    // broad-glob lease_created conflicts from files_touched overlaps.
    t.ok(
        "POST",
        "/v1/leases",
        Some(a),
        Some(json!({ "agent": a, "repo": APP, "globs": ["src/sub/**"] })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/leases",
        Some(b),
        Some(json!({ "agent": b, "repo": APP, "globs": ["src/**"] })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/touches",
        Some(b),
        Some(json!({ "agent": b, "repo": APP, "paths": ["src/lib.rs"] })),
    )
    .await;

    let stats2 = t.ok("GET", "/v1/stats?days=7", None, None).await;
    let bd2 = &stats2["lease_conflict_breakdown"];
    assert_eq!(bd2["lease_created_conflicts"], 3, "{bd2}");
    assert_eq!(bd2["lease_created_events"], 2, "{bd2}");
    assert_eq!(bd2["lease_created_broad_glob_conflicts"], 2, "{bd2}");
    assert_eq!(bd2["lease_created_broad_glob_events"], 1, "{bd2}");
    assert_eq!(bd2["file_touch_overlaps"], 1, "{bd2}");
    assert_eq!(bd2["file_touch_overlap_events"], 1, "{bd2}");
    assert_eq!(stats2["lease_conflicts"], 4, "{stats2}");
    let app2 = stats2["boards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["board"] == "app")
        .unwrap();
    assert_eq!(app2["lease_conflicts"], 4, "{app2}");
    assert_eq!(app2["lease_created_conflicts"], 3, "{app2}");
    assert_eq!(app2["file_touch_overlaps"], 1, "{app2}");
}

#[tokio::test]
async fn board_doing_time_counts_each_cycle_once() {
    let t = T::new();
    let a = "t3:alpha";
    t.board("factory", &[super::REPO]).await;
    t.register(a, Some(super::REPO), None).await;
    let task = t.task(a, "factory", "Twice").await;
    // Ten minutes in doing, done, reopened, then five more and done again.
    assert!(t.claim(a, &task).await.0.is_success());
    t.advance(TimeDelta::minutes(10));
    assert!(t.done(a, &task, check(0)).await.0.is_success());
    let (s, _) = t.patch(a, &task, json!({ "status": "open" })).await;
    assert!(s.is_success());
    t.advance(TimeDelta::minutes(10));
    assert!(t.claim(a, &task).await.0.is_success());
    t.advance(TimeDelta::minutes(5));
    assert!(t.done(a, &task, check(0)).await.0.is_success());

    let s = board_stats(&t, "factory").await;
    assert_eq!(s["tasks_done"], 2);
    assert_eq!(s["doing_minutes_median"], 7.5, "{s}");
}

#[tokio::test]
async fn top_level_doing_stats_exclude_blocked_and_review_time() {
    let t = T::new();
    let (a, b) = ("t3:alpha", "t3:beta");
    t.board("factory", &[super::REPO]).await;
    for agent in [a, b] {
        t.register(agent, Some(super::REPO), None).await;
    }

    // 0 minutes in doing, then 5h blocked + 5h in review: neither doing_minutes_median nor
    // done_under_a_minute counts the 10h parked time.
    let zero_doing = t.task(a, "factory", "Parked immediately").await;
    assert!(t.claim(a, &zero_doing).await.0.is_success());
    assert!(
        t.patch(
            a,
            &zero_doing,
            json!({ "status": "blocked", "blocked_reason": "waiting" }),
        )
        .await
        .0
        .is_success()
    );
    t.advance(TimeDelta::hours(5));
    assert!(
        t.patch(a, &zero_doing, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::hours(5));
    assert!(t.done(a, &zero_doing, check(0)).await.0.is_success());

    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(stats["doing_minutes_median"], 0.0, "{stats}");
    assert_eq!(stats["done_under_a_minute"], 1, "{stats}");
    assert_eq!(
        stats["doing_minutes_median"], stats["boards"][0]["doing_minutes_median"],
        "{stats}"
    );

    // 30 seconds total in doing split across blocked (3h) and review (4h): still under a
    // minute, and excluded parked hours do not inflate doing_minutes_median.
    let split_quick = t.task(a, "factory", "Split quick doing").await;
    assert!(t.claim(a, &split_quick).await.0.is_success());
    t.advance(TimeDelta::seconds(15));
    assert!(
        t.patch(
            a,
            &split_quick,
            json!({ "status": "blocked", "blocked_reason": "waiting" }),
        )
        .await
        .0
        .is_success()
    );
    t.advance(TimeDelta::hours(3));
    assert!(
        t.patch(a, &split_quick, json!({ "status": "doing" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::seconds(15));
    assert!(
        t.patch(a, &split_quick, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::hours(4));
    assert!(t.done(a, &split_quick, check(0)).await.0.is_success());

    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(stats["doing_minutes_median"], 0.25, "{stats}");
    assert_eq!(stats["done_under_a_minute"], 2, "{stats}");
    assert_eq!(
        stats["doing_minutes_median"], stats["boards"][0]["doing_minutes_median"],
        "{stats}"
    );

    // 30 minutes in doing plus 10h parked in blocked and review: not under a minute.
    let long_doing = t.task(a, "factory", "Long doing with parks").await;
    assert!(t.claim(a, &long_doing).await.0.is_success());
    t.advance(TimeDelta::minutes(10));
    assert!(
        t.patch(
            a,
            &long_doing,
            json!({ "status": "blocked", "blocked_reason": "waiting" }),
        )
        .await
        .0
        .is_success()
    );
    t.advance(TimeDelta::hours(5));
    assert!(
        t.patch(a, &long_doing, json!({ "status": "doing" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::minutes(20));
    assert!(
        t.patch(a, &long_doing, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::hours(5));
    assert!(t.done(a, &long_doing, check(0)).await.0.is_success());

    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(stats["doing_minutes_median"], 0.5, "{stats}");
    assert_eq!(stats["done_under_a_minute"], 2, "{stats}");
    assert_eq!(
        stats["doing_minutes_median"], stats["boards"][0]["doing_minutes_median"],
        "{stats}"
    );

    // Taken over while parked in blocked with <1m total doing still does not count as
    // done_under_a_minute, and taking a blocked task keeps it blocked (15s doing = 0.25m,
    // so durations [0.0, 0.25, 0.5, 30.0] have median 0.375).
    let taken_short = t.task(a, "factory", "Taken after park").await;
    assert!(t.claim(a, &taken_short).await.0.is_success());
    t.advance(TimeDelta::seconds(15));
    assert!(
        t.patch(
            a,
            &taken_short,
            json!({ "status": "blocked", "blocked_reason": "waiting" }),
        )
        .await
        .0
        .is_success()
    );
    t.advance(super::stale_after() + TimeDelta::hours(1));
    t.register(b, Some(super::REPO), None).await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{taken_short}/take"),
        Some(b),
        Some(json!({ "agent": b })),
    )
    .await;
    t.advance(TimeDelta::seconds(15));
    assert!(t.done(b, &taken_short, check(0)).await.0.is_success());

    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(stats["doing_minutes_median"], 0.375, "{stats}");
    assert_eq!(stats["done_under_a_minute"], 2, "{stats}");
    assert_eq!(
        stats["doing_minutes_median"], stats["boards"][0]["doing_minutes_median"],
        "{stats}"
    );
}

#[tokio::test]
async fn top_level_and_board_doing_minutes_median_agree_across_blocked_and_review() {
    let t = T::new();
    let a = "t3:alpha";
    t.board("factory", &[super::REPO]).await;
    t.register(a, Some(super::REPO), None).await;

    // Task 1: 4m doing -> 6h blocked -> 6m doing -> 4h review -> done (10m doing).
    let t1 = t.task(a, "factory", "Blocked then review").await;
    assert!(t.claim(a, &t1).await.0.is_success());
    t.advance(TimeDelta::minutes(4));
    assert!(
        t.patch(
            a,
            &t1,
            json!({ "status": "blocked", "blocked_reason": "waiting" }),
        )
        .await
        .0
        .is_success()
    );
    t.advance(TimeDelta::hours(6));
    assert!(
        t.patch(a, &t1, json!({ "status": "doing" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::minutes(6));
    assert!(
        t.patch(a, &t1, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::hours(4));
    assert!(t.done(a, &t1, check(0)).await.0.is_success());

    // Task 2: 20m doing -> 8h blocked -> done directly from blocked (20m doing).
    let t2 = t.task(a, "factory", "Done from blocked").await;
    assert!(t.claim(a, &t2).await.0.is_success());
    t.advance(TimeDelta::minutes(20));
    assert!(
        t.patch(
            a,
            &t2,
            json!({ "status": "blocked", "blocked_reason": "waiting" }),
        )
        .await
        .0
        .is_success()
    );
    t.advance(TimeDelta::hours(8));
    assert!(t.done(a, &t2, check(0)).await.0.is_success());

    // Task 3: 30m doing -> 3h review -> 10m doing -> done, then reopened -> 5h blocked ->
    // 5h review -> done (cycle 1 = 40m doing, cycle 2 = 0m doing).
    let t3 = t.task(a, "factory", "Reopened cycle").await;
    assert!(t.claim(a, &t3).await.0.is_success());
    t.advance(TimeDelta::minutes(30));
    assert!(
        t.patch(a, &t3, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::hours(3));
    assert!(
        t.patch(a, &t3, json!({ "status": "doing" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::minutes(10));
    assert!(t.done(a, &t3, check(0)).await.0.is_success());
    assert!(
        t.patch(a, &t3, json!({ "status": "open" }))
            .await
            .0
            .is_success()
    );
    assert!(t.claim(a, &t3).await.0.is_success());
    assert!(
        t.patch(
            a,
            &t3,
            json!({ "status": "blocked", "blocked_reason": "waiting" }),
        )
        .await
        .0
        .is_success()
    );
    t.advance(TimeDelta::hours(5));
    assert!(
        t.patch(a, &t3, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    t.advance(TimeDelta::hours(5));
    assert!(t.done(a, &t3, check(0)).await.0.is_success());

    // Doing durations across the 4 completions: [0, 10, 20, 40] -> median 15.0.
    let stats = t.ok("GET", "/v1/stats?days=30", None, None).await;
    let boards = stats["boards"].as_array().unwrap();
    assert_eq!(boards.len(), 1, "{stats}");
    assert_eq!(stats["doing_minutes_median"], 15.0, "{stats}");
    assert_eq!(boards[0]["doing_minutes_median"], 15.0, "{stats}");
    assert_eq!(
        stats["doing_minutes_median"], boards[0]["doing_minutes_median"],
        "{stats}"
    );
}

#[tokio::test]
async fn board_pauses_follow_resets_sessions_membership_and_who_was_running() {
    const REPO: &str = "github.com/acme/app";
    let t = T::new();
    let (a, c, d, e, g, h) = (
        "t3:alpha", "t3:gamma", "t3:delta", "t3:echo", "t3:golf", "t3:hotel",
    );
    t.board("factory", &[REPO]).await;
    t.board("quiet", &["github.com/acme/quiet"]).await;
    for agent in [a, c, e, g] {
        t.register(agent, Some(REPO), None).await;
    }
    for agent in [d, h] {
        t.register(agent, None, None).await;
    }
    let state = |agent: &str, body: Value| {
        let path = format!("/v1/agents/{agent}/state");
        let agent = agent.to_owned();
        let t = &t;
        async move { t.ok("POST", &path, Some(&agent), Some(body)).await }
    };
    // Minute 0: d pauses before it joins factory, which it does at minute 1. h works on
    // quiet alone and never pauses.
    state(d, json!({ "state": "paused" })).await;
    t.advance(TimeDelta::minutes(1));
    t.task(d, "factory", "D's").await;
    t.task(h, "quiet", "Quiet").await;
    // g's registration has left the history: it has no state on record.
    t.exec("DELETE FROM events WHERE type = 'agent_registered' AND actor = 't3:golf'");
    // A day later e, silent since it registered, is stale; a, c and g are seen working.
    t.advance(super::stale_after());
    let paused_at = super::start() + TimeDelta::minutes(1) + super::stale_after();
    let until = |minutes: i64| super::iso(paused_at + TimeDelta::minutes(minutes));
    for agent in [a, c, g] {
        t.task(agent, "factory", "Seen").await;
    }
    // a pauses with only c also running, until +30; at +20 it learns the reset is +60, and
    // it runs again at +90: an hour paused.
    state(a, json!({ "state": "paused", "paused_until": until(30) })).await;
    t.advance(TimeDelta::minutes(20));
    state(a, json!({ "state": "paused", "paused_until": until(60) })).await;
    t.advance(TimeDelta::minutes(70));
    t.register(a, Some(REPO), None).await;
    // +100: c pauses with no reset named, with a running again; its session ends at +130,
    // which ends the pause: half an hour.
    t.advance(TimeDelta::minutes(10));
    state(c, json!({ "state": "paused" })).await;
    t.advance(TimeDelta::minutes(30));
    state(c, json!({ "state": "ended" })).await;
    t.advance(TimeDelta::minutes(70));

    let f = board_stats(&t, "factory").await;
    assert_eq!(f["limit_pauses"], 2, "{f}");
    assert_eq!(f["paused_hours"], 1.5, "{f}");
    assert_eq!(f["peak_running_at_pause"], 2, "{f}");
    let q = board_stats(&t, "quiet").await;
    assert_eq!(q["limit_pauses"], 0);
    assert_eq!(q["paused_hours"].to_string(), "0.0", "not -0.0");
    assert_eq!(q["peak_running_at_pause"], Value::Null);
}

#[tokio::test]
async fn web_view_falls_back_to_index() {
    let t = T::new();
    let (s, v) = t.send("GET", "/", &[], None).await;
    assert_eq!(s.as_u16(), 200);
    assert!(v.as_str().unwrap().contains("<html"), "{v}");
    let (s, v) = t.send("GET", "/boards/factory", &[], None).await;
    assert_eq!(s.as_u16(), 200);
    assert!(v.as_str().unwrap().contains("<html"));
    let (s, _) = t.send("GET", "/missing-file.js", &[], None).await;
    assert_eq!(s.as_u16(), 404);
    let (s, v) = t.send("POST", "/boards", &[], None).await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (404, Some("not_found")));
}

#[tokio::test]
async fn the_named_coordinator_keeps_its_role_when_it_registers_again() {
    let t = T::new();
    let lead = "t3:lead";
    let worker = "t3:worker";
    t.register(lead, None, None).await;
    t.register(worker, None, None).await;
    t.board("auto", &[]).await;
    t.ok(
        "PATCH",
        "/v1/boards/auto",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/auto/coordinator",
        Some(lead),
        Some(json!({ "device": "mac", "agent": lead })),
    )
    .await;
    let role = |v: serde_json::Value| v["role"].as_str().unwrap().to_owned();
    assert_eq!(
        role(t.ok("GET", "/v1/agents/t3:lead", None, None).await),
        "coordinator"
    );
    // The session-start hook registers every agent as a worker.
    assert_eq!(role(t.register(lead, None, None).await), "coordinator");
    assert_eq!(role(t.register(worker, None, None).await), "worker");
}

#[tokio::test]
async fn html_carries_security_headers() {
    use tower::ServiceExt as _;
    let t = T::new();
    // `/index.html` is the file itself when `web/dist` is built, else a 404; both carry
    // the headers.
    for path in ["/", "/asks/3", "/index.html"] {
        let req = axum::http::Request::get(path)
            .body(axum::body::Body::empty())
            .unwrap();
        let response = t.app.clone().oneshot(req).await.unwrap();
        let headers = response.headers();
        let csp = headers["content-security-policy"].to_str().unwrap();
        assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
        assert!(csp.contains("script-src 'self'"), "{csp}");
        assert_eq!(headers["x-content-type-options"], "nosniff");
    }
}

#[tokio::test]
async fn mixed_case_board_repos_match_agents_from_any_url_form() {
    let t = T::new();
    let board = t.board("mixed", &["github.com/MyOrg/Repo"]).await;
    assert_eq!(board["repos"], json!(["github.com/myorg/repo"]));
    t.board("digits", &["git@github.com:12345/Repo.git"]).await;
    let agent = t
        .register("t3:alpha", Some("git@github.com:MyOrg/Repo.git"), None)
        .await;
    assert_eq!(agent["repo"], "github.com/myorg/repo");
    t.register("t3:beta", Some("https://github.com/12345/repo"), None)
        .await;
    assert_eq!(
        t.count(
            "SELECT count(*) FROM board_members WHERE \
             (board = 'mixed' AND agent = 't3:alpha') OR (board = 'digits' AND agent = 't3:beta')"
        ),
        2
    );
}

#[tokio::test]
async fn local_repo_keys_record_list_match_and_refuse_absolute_paths() {
    let t = T::new();

    // A board can record a local repo key (normalized to lowercase), and GET /v1/boards lists it.
    let board = t
        .ok(
            "POST",
            "/v1/boards",
            None,
            Some(json!({
                "slug": "research",
                "title": "Research",
                "repos": ["LOCAL://Masters", "github.com/Acme/Paper"],
            })),
        )
        .await;
    assert_eq!(
        board["repos"],
        json!(["local://masters", "github.com/acme/paper"])
    );
    let list = t.ok("GET", "/v1/boards", None, None).await;
    assert_eq!(
        list[0]["repos"],
        json!(["local://masters", "github.com/acme/paper"])
    );

    // Server refuses absolute device paths and multi-segment paths in local keys everywhere.
    for bad in [
        "/Users/alice/project",
        "local:///Users/alice/project",
        "local://Users/alice/project",
        "local://C:\\Users\\alice\\project",
        "local://C:/Users/alice/project",
        "local://../masters",
        "local://",
        "file:///Users/alice/project",
    ] {
        let (code, err, v) = t
            .fail(
                "POST",
                "/v1/boards",
                None,
                Some(json!({ "slug": "bad", "title": "Bad", "repos": [bad] })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "create {bad}: {v}");

        let (code, err, v) = t
            .fail(
                "PATCH",
                "/v1/boards/research",
                None,
                Some(json!({ "repos": [bad] })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "update {bad}: {v}");

        let (code, err, v) = t
            .fail(
                "POST",
                "/v1/leases",
                Some("t3:alpha"),
                Some(json!({ "agent": "t3:alpha", "repo": bad, "globs": ["src/**"] })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "lease {bad}: {v}");

        let (code, err, v) = t
            .fail(
                "POST",
                "/v1/touches",
                Some("t3:alpha"),
                Some(json!({ "agent": "t3:alpha", "repo": bad, "paths": ["src/a.rs"] })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "touch {bad}: {v}");

        let (code, err, v) = t
            .fail(
                "POST",
                "/v1/agents",
                None,
                Some(json!({
                    "id": "t3:bad-repo",
                    "runtime": "claude",
                    "device": "mac",
                    "repo": bad,
                })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "agent {bad}: {v}");

        let (code, err, v) = t
            .fail(
                "POST",
                "/v1/tasks",
                None,
                Some(json!({
                    "board": "research",
                    "title": "Bad repo task",
                    "repo": bad,
                })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "task {bad}: {v}");
    }

    // Agents, tasks, leases, and touches match `local://masters` like any remote repo key.
    let alpha = t.register("t3:alpha", Some("local://Masters"), None).await;
    assert_eq!(alpha["repo"], "local://masters");
    assert_eq!(
        t.count(
            "SELECT count(*) FROM board_members WHERE board = 'research' AND agent = 't3:alpha'"
        ),
        1
    );
    let beta = t.register("t3:beta", Some("local://masters"), None).await;
    assert_eq!(beta["repo"], "local://masters");

    let task = t.task("t3:alpha", "research", "Draft chapter").await;
    let leased = t
        .ok(
            "POST",
            "/v1/leases",
            Some("t3:alpha"),
            Some(json!({
                "agent": "t3:alpha",
                "repo": "local://masters",
                "task": task,
                "globs": ["notes/ch1.md"],
            })),
        )
        .await;
    assert_eq!(leased["leases"][0]["repo"], "local://masters");
    assert_eq!(leased["warning"], Value::Null);

    let listed = t
        .ok("GET", "/v1/leases?repo=local%3A%2F%2Fmasters", None, None)
        .await;
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["repo"], "local://masters");

    let touched = t
        .ok(
            "POST",
            "/v1/touches",
            Some("t3:beta"),
            Some(json!({
                "agent": "t3:beta",
                "repo": "local://masters",
                "paths": ["notes/ch1.md"],
            })),
        )
        .await;
    assert_eq!(touched["overlaps"].as_array().unwrap().len(), 1);
    assert_eq!(touched["overlaps"][0]["agent"], "t3:alpha");
    assert_eq!(touched["overlaps"][0]["path"], "notes/ch1.md");
}

#[tokio::test]
async fn only_the_user_raises_parallel_tasks_and_anyone_lowers_it() {
    let t = T::new();
    let board = t.board("factory", &[]).await;
    assert_eq!(board["parallel_tasks"], 1, "one task at a time by default");

    // Out of range: the error says what to send.
    for n in [0, 5] {
        let (code, err, v) = t
            .fail(
                "PATCH",
                "/v1/boards/factory",
                None,
                Some(json!({ "parallel_tasks": n })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");
        assert!(
            v["next"].as_str().unwrap().contains("between 1 and 4"),
            "{v}"
        );
    }

    // An agent may not raise it: more tasks at once spend the shared usage limit.
    let (code, err, v) = t
        .fail(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "parallel_tasks": 2 })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // The user may; the event names the field.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "parallel_tasks": 3 })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["parallel_tasks"], 3);
    let page = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let last = page["events"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(
        (&last["type"], &last["payload"]["fields"]),
        (&json!("board_updated"), &json!(["parallel_tasks"]))
    );

    // Restating or lowering it is open to anyone.
    for n in [3, 2] {
        let v = t
            .ok(
                "PATCH",
                "/v1/boards/factory",
                None,
                Some(json!({ "parallel_tasks": n })),
            )
            .await;
        assert_eq!(v["parallel_tasks"], n);
    }
}

/// Board events of `board` that change its status, as (actor, new status).
async fn status_events(t: &T, board: &str) -> Vec<(Value, Value)> {
    let page = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    page["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["board"] == board && !e["payload"]["status"].is_null())
        .map(|e| (e["actor"].clone(), e["payload"]["status"].clone()))
        .collect()
}

fn resume_feedback_board(t: &T) -> bool {
    t.state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            crate::ops::boards::resume_feedback_board,
        )
        .unwrap()
}

#[tokio::test]
async fn the_feedback_board_is_never_paused() {
    let t = T::new();
    let status = |s: &str| Some(json!({ "status": s }));
    t.board("board-feedback", &[]).await;
    t.board("factory", &[]).await;

    // A pause of it is dropped, from an agent or the user, so an older client's pause of
    // every board goes on; the rest of the change still applies.
    let kept = t
        .ok("PATCH", "/v1/boards/board-feedback", None, status("paused"))
        .await;
    assert_eq!(kept["status"], "active");
    let (code, kept) = t
        .as_user("PATCH", "/v1/boards/board-feedback", status("paused"))
        .await;
    assert!(code.is_success(), "{kept}");
    assert_eq!(kept["status"], "active");
    let goal = Some(json!({ "goal": "triage", "status": "paused" }));
    let kept = t.ok("PATCH", "/v1/boards/board-feedback", None, goal).await;
    assert_eq!(
        (&kept["status"], &kept["goal"]),
        (&json!("active"), &json!("triage"))
    );
    assert!(status_events(&t, "board-feedback").await.is_empty());

    // Other boards pause; closing the feedback board, to retire it, is still allowed.
    let paused = t
        .ok("PATCH", "/v1/boards/factory", None, status("paused"))
        .await;
    assert_eq!(paused["status"], "paused");
    let closed = t
        .ok("PATCH", "/v1/boards/board-feedback", None, status("closed"))
        .await;
    assert_eq!(closed["status"], "closed");
    assert!(
        !resume_feedback_board(&t),
        "a closed feedback board stays closed"
    );
}

#[tokio::test]
async fn the_sweep_resumes_a_feedback_board_paused_before_the_rule() {
    let t = T::new();
    for slug in ["board-feedback", "factory"] {
        t.board(slug, &[]).await;
    }
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "status": "paused" })),
    )
    .await;
    // The state an older server left: paused, with the time of the pause.
    t.exec(
        "UPDATE boards SET status = 'paused', paused_at = updated_at \
         WHERE slug = 'board-feedback'",
    );

    assert!(resume_feedback_board(&t));
    let feedback = t.ok("GET", "/v1/boards/board-feedback", None, None).await;
    assert_eq!(feedback["status"], "active");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM boards WHERE slug = 'board-feedback' AND paused_at IS NULL"),
        1
    );
    assert_eq!(
        status_events(&t, "board-feedback").await,
        [(json!("server"), json!("active"))],
        "announced, so the daemon wakes its coordinator"
    );
    let factory = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(factory["status"], "paused", "only the feedback board");
    assert!(!resume_feedback_board(&t), "nothing left to resume");
}

#[tokio::test]
async fn resuming_a_board_works_without_a_feedback_board() {
    let t = T::new();
    t.board("factory", &[]).await;
    let status = |s: &str| Some(json!({ "status": s }));
    t.ok("PATCH", "/v1/boards/factory", None, status("paused"))
        .await;
    let resumed = t
        .ok("PATCH", "/v1/boards/factory", None, status("active"))
        .await;
    assert_eq!(resumed["status"], "active");
    assert!(!resume_feedback_board(&t), "no feedback board to resume");
}

const APPROVED: &str = "/v1/boards/factory/approved";

/// Sends as the user's login, speaking for agent `t3:alpha`.
async fn approved(t: &T, body: Value) -> (u16, Value) {
    let bearer = format!("Bearer {}", t.user_token);
    let headers = [
        ("authorization", bearer.as_str()),
        ("x-board-agent", "t3:alpha"),
    ];
    let (s, v) = t.send("POST", APPROVED, &headers, Some(body)).await;
    (s.as_u16(), v)
}

async fn board_updates(t: &T) -> Vec<Value> {
    let page = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    page["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "board_updated")
        .cloned()
        .collect()
}

#[tokio::test]
async fn an_approved_change_is_applied_and_names_the_agent_and_the_words() {
    let t = T::new();
    t.board("factory", &[]).await;
    t.register("t3:alpha", None, None).await;
    let (s, board) = approved(
        &t,
        json!({ "said": "make it scale to 2", "change": { "parallel_tasks": 2 } }),
    )
    .await;
    assert_eq!(s, 200, "{board}");
    assert_eq!(board["parallel_tasks"], 2);
    let events = board_updates(&t).await;
    let event = events.last().unwrap();
    assert_eq!(event["actor"], "t3:alpha", "{event}");
    assert_eq!(
        event["payload"],
        json!({
            "fields": ["parallel_tasks"], "parallel_tasks": 2, "approved": "said",
            "said": "make it scale to 2", "device": "phone",
        })
    );

    // A use that changes nothing still leaves its event.
    let (s, _) = approved(
        &t,
        json!({ "said": "make it scale to 2", "change": { "parallel_tasks": 2 } }),
    )
    .await;
    assert_eq!(s, 200);
    let again = board_updates(&t).await;
    assert_eq!(again.len(), events.len() + 1);
    assert_eq!(again.last().unwrap()["payload"]["fields"], json!([]));
}

#[tokio::test]
async fn an_approved_change_takes_the_users_login_and_only_the_listed_settings() {
    let t = T::new();
    t.board("factory", &[]).await;
    // A device token is refused, and told the two routes.
    let (code, err, v) = t
        .fail(
            "POST",
            APPROVED,
            Some("t3:alpha"),
            Some(json!({ "said": "make it 2", "change": { "parallel_tasks": 2 } })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains("board approved board update") && next.contains("ask_user"),
        "{v}"
    );

    for body in [
        // The words are required.
        json!({ "change": { "parallel_tasks": 2 } }),
        json!({ "said": " ", "change": { "parallel_tasks": 2 } }),
        json!({ "said": "x".repeat(501), "change": { "parallel_tasks": 2 } }),
        // So is a setting, in range.
        json!({ "said": "go", "change": {} }),
        json!({ "said": "go", "change": { "parallel_tasks": 5 } }),
        // No other board setting passes, beside a listed one or in its place.
        json!({ "said": "go", "change": { "status": "closed" } }),
        json!({ "said": "go", "change": { "parallel_tasks": 2, "autopilot": true } }),
        json!({ "said": "go", "change": { "parallel_tasks": 2 }, "title": "Mine" }),
    ] {
        let (s, v) = approved(&t, body.clone()).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (400, Some("invalid")),
            "{body} {v}"
        );
    }
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(
        (board["parallel_tasks"].as_u64(), board["title"].as_str()),
        (Some(1), Some("Board factory"))
    );
    assert_eq!(board_updates(&t).await.len(), 0);
}

#[tokio::test]
async fn the_refusals_of_user_only_settings_name_both_routes() {
    let t = T::new();
    t.board("factory", &[]).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "usage_stop_at": 90 })),
    )
    .await;
    for (body, flag) in [
        (json!({ "parallel_tasks": 2 }), "--parallel-tasks <n>"),
        (json!({ "usage_stop_at": 100 }), "--usage-stop-at <n>"),
        (json!({ "temporary": true }), "--temporary true"),
    ] {
        let (code, err, v) = t
            .fail("PATCH", "/v1/boards/factory", None, Some(body))
            .await;
        assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");
        let next = v["next"].as_str().unwrap();
        assert!(next.contains("ask_user with change"), "{v}");
        assert!(
            next.contains(&format!(
                "board approved board update factory {flag} --said"
            )),
            "{v}"
        );
    }
}

#[tokio::test]
async fn an_approved_change_needs_a_registered_agent_and_writes_only_what_changed() {
    let t = T::new();
    t.board("factory", &[]).await;
    let body = json!({ "said": "make it 2", "change": { "parallel_tasks": 2 } });
    // Without an agent the event would name nobody: refused, and nothing is written.
    let (s, v) = t.as_user("POST", APPROVED, Some(body.clone())).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    // So is an agent the board does not know.
    let (s, v) = approved(&t, body.clone()).await;
    assert_eq!((s, v["code"].as_str()), (404, Some("not_found")), "{v}");
    assert_eq!(board_updates(&t).await.len(), 0);

    t.register("t3:alpha", None, None).await;
    let (s, v) = approved(&t, body.clone()).await;
    assert_eq!(s, 200, "{v}");
    let updated_at = v["updated_at"].clone();
    // A repeat changes no value: its event is kept, the board is not written again.
    t.advance(TimeDelta::seconds(60));
    let (s, v) = approved(&t, body).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["updated_at"], updated_at);
    let events = board_updates(&t).await;
    assert_eq!(events.len(), 2);
    assert_eq!(events[1]["payload"]["fields"], json!([]));
    assert_eq!(events[1]["payload"]["said"], "make it 2");
}

#[tokio::test]
async fn verdict_judges_defaults_to_true_and_toggles_with_board_updated_event() {
    let t = T::new();
    let board = t.board("factory", &[]).await;
    assert_eq!(board["verdict_judges"], true);

    let off = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "verdict_judges": false })),
        )
        .await;
    assert_eq!(off["verdict_judges"], false);
    let events = board_updates(&t).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["payload"]["fields"], json!(["verdict_judges"]));

    // Restating the same value emits no second event.
    let same = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "verdict_judges": false })),
        )
        .await;
    assert_eq!(same["verdict_judges"], false);
    assert_eq!(board_updates(&t).await.len(), 1);

    let on = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "verdict_judges": true })),
        )
        .await;
    assert_eq!(on["verdict_judges"], true);
    let events = board_updates(&t).await;
    assert_eq!(events.len(), 2);
    assert_eq!(events[1]["payload"]["fields"], json!(["verdict_judges"]));
}

#[tokio::test]
async fn timed_board_limits_expire_and_restore_with_an_event() {
    let t = T::new();
    let at = |minutes: i64| super::iso(super::start() + TimeDelta::minutes(minutes));
    t.board("factory", &[]).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "usage_stop_at": 90 })),
    )
    .await;
    t.register("t3:alpha", None, None).await;

    // Invalid until: not in the future, or sent without parallel_tasks/usage_stop_at.
    for body in [
        json!({ "said": "lift", "change": { "parallel_tasks": 2, "until": at(0) } }),
        json!({ "said": "lift", "change": { "parallel_tasks": 2, "until": at(-5) } }),
        json!({ "said": "temp", "change": { "temporary": true, "until": at(60) } }),
    ] {
        let (s, v) = approved(&t, body.clone()).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (400, Some("invalid")),
            "{body} {v}"
        );
    }
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "goal": "No limit", "until": at(60) })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    // Approved timed raise of both parallel_tasks and usage_stop_at until +60m.
    let (s, board) = approved(
        &t,
        json!({
            "said": "lift limits until reset",
            "change": { "parallel_tasks": 3, "usage_stop_at": 99, "until": at(60) }
        }),
    )
    .await;
    assert_eq!(s, 200, "{board}");
    assert_eq!(board["parallel_tasks"], 3);
    assert_eq!(board["parallel_tasks_prev"], 1);
    assert_eq!(board["parallel_tasks_until"], at(60));
    assert_eq!(board["usage_stop_at"], 99);
    assert_eq!(board["usage_stop_at_prev"], 90);
    assert_eq!(board["usage_stop_at_until"], at(60));

    let events = board_updates(&t).await;
    let last = events.last().unwrap();
    assert_eq!(last["actor"], "t3:alpha");
    assert_eq!(last["payload"]["approved"], "said");
    assert_eq!(last["payload"]["said"], "lift limits until reset");
    assert_eq!(last["payload"]["until"], at(60));

    // Before expiry (+30m): sweep changes nothing.
    t.advance(TimeDelta::minutes(30));
    let swept = t
        .state
        .write(crate::ops::boards::sweep_expired_limits)
        .await
        .unwrap();
    assert_eq!(swept, 0);

    // Extending parallel_tasks to 4 until +120m keeps the original permanent baseline (1).
    let (s, extended) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "parallel_tasks": 4, "until": at(120) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{extended}");
    assert_eq!(extended["parallel_tasks"], 4);
    assert_eq!(extended["parallel_tasks_prev"], 1);
    assert_eq!(extended["parallel_tasks_until"], at(120));
    assert_eq!(extended["usage_stop_at"], 99);
    assert_eq!(extended["usage_stop_at_until"], at(60));

    // At +60m: usage_stop_at expires back to 90; parallel_tasks stays 4 until +120m.
    t.advance(TimeDelta::minutes(30));
    let swept = t
        .state
        .write(crate::ops::boards::sweep_expired_limits)
        .await
        .unwrap();
    assert_eq!(swept, 1);
    let mid = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(mid["usage_stop_at"], 90);
    assert!(mid.get("usage_stop_at_until").is_none(), "{mid}");
    assert!(mid.get("usage_stop_at_prev").is_none(), "{mid}");
    assert_eq!(mid["parallel_tasks"], 4);
    assert_eq!(mid["parallel_tasks_prev"], 1);
    assert_eq!(mid["parallel_tasks_until"], at(120));

    let events = board_updates(&t).await;
    let ev = events.last().unwrap();
    assert_eq!(ev["actor"], "server", "{ev}");
    assert_eq!(ev["payload"]["expired"], true);
    assert_eq!(ev["payload"]["usage_stop_at"], 90);
    assert_eq!(
        ev["payload"]["restored"]["usage_stop_at"],
        json!({ "from": 99, "to": 90, "until": at(60) })
    );

    // At +120m: parallel_tasks expires back to 1.
    t.advance(TimeDelta::minutes(60));
    let swept = t
        .state
        .write(crate::ops::boards::sweep_expired_limits)
        .await
        .unwrap();
    assert_eq!(swept, 1);
    let done = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(done["parallel_tasks"], 1);
    assert!(done.get("parallel_tasks_until").is_none(), "{done}");
    assert!(done.get("parallel_tasks_prev").is_none(), "{done}");

    let events = board_updates(&t).await;
    let ev = events.last().unwrap();
    assert_eq!(ev["actor"], "server", "{ev}");
    assert_eq!(ev["payload"]["expired"], true);
    assert_eq!(ev["payload"]["parallel_tasks"], 1);
    assert_eq!(
        ev["payload"]["restored"]["parallel_tasks"],
        json!({ "from": 4, "to": 1, "until": at(120) })
    );

    // A permanent update clears an active timer so the sweep does not revert it.
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "parallel_tasks": 2, "until": at(180) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, perm) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "parallel_tasks": 2 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{perm}");
    assert!(perm.get("parallel_tasks_until").is_none(), "{perm}");
    t.advance(TimeDelta::minutes(90));
    let swept = t
        .state
        .write(crate::ops::boards::sweep_expired_limits)
        .await
        .unwrap();
    assert_eq!(swept, 0);
    assert_eq!(
        t.ok("GET", "/v1/boards/factory", None, None).await["parallel_tasks"],
        2
    );

    // Non-user agents cannot make a timed raise permanent or extend its expiry above baseline,
    // but can restore early back to baseline.
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "parallel_tasks": 4, "usage_stop_at": 99, "until": at(240) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    for forbidden_body in [
        json!({ "parallel_tasks": 4 }),
        json!({ "parallel_tasks": 3 }),
        json!({ "parallel_tasks": 4, "until": at(300) }),
        json!({ "usage_stop_at": 99 }),
        json!({ "usage_stop_at": 95 }),
        json!({ "usage_stop_at": 99, "until": at(300) }),
    ] {
        let (code, err, v) = t
            .fail(
                "PATCH",
                "/v1/boards/factory",
                Some("t3:alpha"),
                Some(forbidden_body.clone()),
            )
            .await;
        assert_eq!(
            (code, err.as_str()),
            (403, "forbidden"),
            "{forbidden_body} {v}"
        );
    }
    // Restoring back to baseline (2 / 90) by a non-user is allowed and clears the timer.
    let restored = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            Some("t3:alpha"),
            Some(json!({ "parallel_tasks": 2, "usage_stop_at": 90 })),
        )
        .await;
    assert_eq!(restored["parallel_tasks"], 2);
    assert!(restored.get("parallel_tasks_until").is_none());
    assert_eq!(restored["usage_stop_at"], 90);
    assert!(restored.get("usage_stop_at_until").is_none());

    // Sending `until` when new_val == baseline stores no timer and emits no `until` in payload.
    let (s, same) = approved(
        &t,
        json!({ "said": "noop timed", "change": { "parallel_tasks": 2, "until": at(300) } }),
    )
    .await;
    assert_eq!(s, 200, "{same}");
    assert!(same.get("parallel_tasks_until").is_none(), "{same}");
    let ev = board_updates(&t).await.pop().unwrap();
    assert!(ev["payload"].get("until").is_none(), "{ev}");
}

#[tokio::test]
async fn goal_review_every_secs_validates_persists_audits_and_defaults_feedback_board() {
    let t = T::new();
    let board = t.board("factory", &[]).await;
    assert!(board.get("goal_review_every_secs").is_none(), "{board}");

    // Feedback board gets `kind = "inbox"` and `goal_review_every_secs = 0` (goal review off)
    // by default when created.
    let fb = t.board("board-feedback", &[]).await;
    assert_eq!(fb["kind"], "inbox");
    assert_eq!(fb["goal_review_every_secs"], 0);

    // Out-of-range values are rejected with 400 invalid (`0` is valid and disables goal review).
    for bad in [1u64, 59, 604_801] {
        let (code, err, v) = t
            .fail(
                "PATCH",
                "/v1/boards/factory",
                None,
                Some(json!({ "goal_review_every_secs": bad })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{bad}: {v}");
    }

    // Any caller (device token) may set, raise, lower, and clear `goal_review_every_secs`.
    let set = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "goal_review_every_secs": 3600 })),
        )
        .await;
    assert_eq!(set["goal_review_every_secs"], 3600);
    let events = board_updates(&t).await;
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0]["payload"]["fields"],
        json!(["goal_review_every_secs"])
    );

    // Restating the same value emits no duplicate audit event.
    let same = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "goal_review_every_secs": 3600 })),
        )
        .await;
    assert_eq!(same["goal_review_every_secs"], 3600);
    assert_eq!(board_updates(&t).await.len(), 1);

    // Raising by a non-user caller is allowed.
    let raised = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "goal_review_every_secs": 21_600 })),
        )
        .await;
    assert_eq!(raised["goal_review_every_secs"], 21_600);
    assert_eq!(board_updates(&t).await.len(), 2);

    // Clearing with explicit `null` removes the field and records an audit event.
    let cleared = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "goal_review_every_secs": null })),
        )
        .await;
    assert!(cleared.get("goal_review_every_secs").is_none(), "{cleared}");
    let events = board_updates(&t).await;
    assert_eq!(events.len(), 3);
    assert_eq!(
        events[2]["payload"]["fields"],
        json!(["goal_review_every_secs"])
    );
}

#[tokio::test]
async fn board_deploy_mode_defaults_updates_audits_and_rejects_unknown() {
    let t = T::new();
    let created = t.board("factory", &[]).await;
    assert_eq!(created["deploy_mode"], "auto");

    // Reject unknown values with 400 invalid and an actionable hint.
    let (status, code, err) = t
        .fail(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "deploy_mode": "future_mode" })),
        )
        .await;
    assert_eq!((status, code.as_str()), (400, "invalid"), "{err}");
    assert!(
        err["next"]
            .as_str()
            .unwrap_or("")
            .contains("auto or manual"),
        "{err}"
    );

    // Switch to manual deploy mode and verify audit trail.
    let manual = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "deploy_mode": "manual" })),
        )
        .await;
    assert_eq!(manual["deploy_mode"], "manual");
    let events = board_updates(&t).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["payload"]["fields"], json!(["deploy_mode"]));
    assert_eq!(events[0]["payload"]["deploy_mode"], "manual");

    // Restating the same value emits no duplicate audit event.
    let same = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "deploy_mode": "manual" })),
        )
        .await;
    assert_eq!(same["deploy_mode"], "manual");
    assert_eq!(board_updates(&t).await.len(), 1);

    // Switch back to auto.
    let back = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "deploy_mode": "auto" })),
        )
        .await;
    assert_eq!(back["deploy_mode"], "auto");
    let events = board_updates(&t).await;
    assert_eq!(events.len(), 2);
    assert_eq!(events[1]["payload"]["deploy_mode"], "auto");
}

#[tokio::test]
async fn board_requires_updates_validates_clears_and_audits() {
    let t = T::new();
    let created = t
        .ok(
            "POST",
            "/v1/boards",
            None,
            Some(json!({ "slug": "orca-plugins", "title": "orca-plugins" })),
        )
        .await;
    assert!(
        created.get("requires").is_none(),
        "empty board requires should be omitted on the wire: {created}"
    );

    // Reject empty, whitespace, and over-limit entries with 400 invalid.
    for bad in [
        json!([""]),
        json!(["os:mac os"]),
        json!((0..21).map(|i| format!("cap:{i}")).collect::<Vec<_>>()),
    ] {
        let (status, code, err) = t
            .fail(
                "PATCH",
                "/v1/boards/orca-plugins",
                None,
                Some(json!({ "requires": bad })),
            )
            .await;
        assert_eq!((status, code.as_str()), (400, "invalid"), "{err}");
    }

    // Set requires (trim + deduplicate preserving order) and verify audit trail.
    let updated = t
        .ok(
            "PATCH",
            "/v1/boards/orca-plugins",
            None,
            Some(json!({ "requires": [" os:macos ", "arch:arm64", "os:macos"] })),
        )
        .await;
    assert_eq!(updated["requires"], json!(["os:macos", "arch:arm64"]));

    let fetched = t.ok("GET", "/v1/boards/orca-plugins", None, None).await;
    assert_eq!(fetched["requires"], json!(["os:macos", "arch:arm64"]));

    let events = board_updates(&t).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["payload"]["fields"], json!(["requires"]));
    assert_eq!(
        events[0]["payload"]["requires"],
        json!(["os:macos", "arch:arm64"])
    );

    // Restating the same values emits no duplicate audit event.
    let same = t
        .ok(
            "PATCH",
            "/v1/boards/orca-plugins",
            None,
            Some(json!({ "requires": ["os:macos", "arch:arm64"] })),
        )
        .await;
    assert_eq!(same["requires"], json!(["os:macos", "arch:arm64"]));
    assert_eq!(board_updates(&t).await.len(), 1);

    // Clearing with [] removes requires and records the change.
    let cleared = t
        .ok(
            "PATCH",
            "/v1/boards/orca-plugins",
            None,
            Some(json!({ "requires": [] })),
        )
        .await;
    assert!(cleared.get("requires").is_none(), "{cleared}");
    let events = board_updates(&t).await;
    assert_eq!(events.len(), 2);
    assert_eq!(events[1]["payload"]["fields"], json!(["requires"]));
    assert_eq!(events[1]["payload"]["requires"], json!([]));
}

#[tokio::test]
async fn board_status_transitions_refuse_closed_to_paused_and_allow_legal_moves() {
    let t = T::new();
    let status = |s: &str| Some(json!({ "status": s }));
    t.board("factory", &[]).await;
    t.board("board-feedback", &[]).await;

    // active <-> paused works and manages paused_at.
    let paused = t
        .ok("PATCH", "/v1/boards/factory", None, status("paused"))
        .await;
    assert_eq!(paused["status"], "paused");
    assert!(!paused["paused_at"].is_null());

    let resumed = t
        .ok("PATCH", "/v1/boards/factory", None, status("active"))
        .await;
    assert_eq!(resumed["status"], "active");
    assert!(resumed["paused_at"].is_null());

    // paused -> closed works.
    t.ok("PATCH", "/v1/boards/factory", None, status("paused"))
        .await;
    let closed = t
        .ok("PATCH", "/v1/boards/factory", None, status("closed"))
        .await;
    assert_eq!(closed["status"], "closed");
    assert!(closed["paused_at"].is_null());

    // closed -> paused is refused for both agent/device and user callers with an actionable
    // next hint, leaving other fields untouched and emitting no board_updated event.
    let events_before = status_events(&t, "factory").await.len();
    let (code, err_code, err) = t
        .fail(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "status": "paused", "goal": "should not apply" })),
        )
        .await;
    assert_eq!(
        (code, err_code.as_str()),
        (400, "invalid_transition"),
        "{err}"
    );
    assert!(
        err["next"]
            .as_str()
            .is_some_and(|n| n.contains("--status active")),
        "expected actionable reopen hint: {err}"
    );
    let (user_status, user_err) = t
        .as_user("PATCH", "/v1/boards/factory", status("paused"))
        .await;
    assert_eq!(
        (user_status.as_u16(), user_err["code"].as_str()),
        (400, Some("invalid_transition")),
        "{user_err}"
    );
    let still_closed = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(still_closed["status"], "closed");
    assert_eq!(still_closed["goal"], "");
    assert_eq!(status_events(&t, "factory").await.len(), events_before);

    // Same-status closed -> closed is an allowed no-op; closed -> active reopens; active -> closed works.
    let same = t
        .ok("PATCH", "/v1/boards/factory", None, status("closed"))
        .await;
    assert_eq!(same["status"], "closed");
    assert_eq!(status_events(&t, "factory").await.len(), events_before);

    let reopened = t
        .ok("PATCH", "/v1/boards/factory", None, status("active"))
        .await;
    assert_eq!(reopened["status"], "active");
    let reclosed = t
        .ok("PATCH", "/v1/boards/factory", None, status("closed"))
        .await;
    assert_eq!(reclosed["status"], "closed");

    // Closing the feedback board and then attempting closed -> paused is also refused.
    t.ok("PATCH", "/v1/boards/board-feedback", None, status("closed"))
        .await;
    let (code, err_code, err) = t
        .fail("PATCH", "/v1/boards/board-feedback", None, status("paused"))
        .await;
    assert_eq!(
        (code, err_code.as_str()),
        (400, "invalid_transition"),
        "{err}"
    );
    assert!(
        err["next"]
            .as_str()
            .is_some_and(|n| n.contains("--status active")),
        "expected actionable reopen hint: {err}"
    );
}

#[tokio::test]
async fn board_missing_not_found_names_existing_boards_in_next_hint() {
    let t = T::new();

    // With no boards created yet, fall back cleanly while still naming GET /v1/boards.
    let (code, err_code, empty_err) = t.fail("GET", "/v1/boards/nosuch", None, None).await;
    assert_eq!((code, err_code.as_str()), (404, "not_found"), "{empty_err}");
    assert_eq!(empty_err["message"], "board nosuch does not exist");
    let empty_next = empty_err["next"].as_str().unwrap();
    assert!(empty_next.contains("GET /v1/boards"), "{empty_next}");

    // With boards present, the next hint names them sorted and points at both GET /v1/boards
    // and board_status board="all".
    t.board("zeta", &[]).await;
    t.board("alpha", &[]).await;
    let (code, err_code, err) = t.fail("GET", "/v1/boards/nosuch", None, None).await;
    assert_eq!((code, err_code.as_str()), (404, "not_found"), "{err}");
    assert_eq!(err["message"], "board nosuch does not exist");
    let next = err["next"].as_str().unwrap();
    assert!(
        next.contains("boards: alpha, zeta")
            && next.contains("GET /v1/boards")
            && next.contains("board_status board=\"all\""),
        "expected existing board slugs and listing hint: {next}"
    );

    // With more than 20 boards, the hint caps at 20 slugs and marks truncation.
    for i in 1..=21 {
        t.board(&format!("b{i:02}"), &[]).await;
    }
    let (code, err_code, capped) = t.fail("GET", "/v1/boards/nosuch", None, None).await;
    assert_eq!((code, err_code.as_str()), (404, "not_found"), "{capped}");
    let capped_next = capped["next"].as_str().unwrap();
    assert!(
        capped_next.contains("alpha")
            && capped_next.contains("b19")
            && !capped_next.contains("b20")
            && !capped_next.contains("zeta")
            && capped_next.contains(", ...")
            && capped_next.contains("GET /v1/boards"),
        "expected capped board slug hint: {capped_next}"
    );
}
