use chrono::{SecondsFormat, TimeDelta};
use serde_json::{Value, json};

use super::{REPO, T, start};

const ME: &str = "t3:me";

fn at(minutes: i64) -> String {
    (start() + TimeDelta::minutes(minutes)).to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// A report read `minutes` after the start, with the given 5h and weekly percents.
fn reading(minutes: i64, five_hour: f64, week: f64) -> Value {
    json!({
        "five_hour": { "percent": five_hour, "resets_at": at(minutes + 120) },
        "seven_day": { "percent": week, "resets_at": at(minutes + 3 * 24 * 60) },
        "read_at": at(minutes),
    })
}

async fn snapshot(t: &T, query: &str) -> String {
    t.ok("GET", &format!("/v1/snapshot?{query}"), Some(ME), None)
        .await["text"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn usage_line(snapshot: &str) -> Option<&str> {
    snapshot.lines().find(|l| l.starts_with("usage: "))
}

#[tokio::test]
async fn devices_report_usage_and_the_newest_reading_wins() {
    let t = T::new();
    assert_eq!(t.ok("GET", "/v1/usage", None, None).await, Value::Null);

    let v = t
        .ok("PUT", "/v1/usage", None, Some(reading(0, 12.0, 74.0)))
        .await;
    assert_eq!(v["device"], "mac");
    assert_eq!(v["seven_day"]["percent"], 74.0);

    // An older reading, say from a device whose poll was slow, does not replace it.
    let v = t
        .ok("PUT", "/v1/usage", None, Some(reading(-5, 99.0, 99.0)))
        .await;
    assert_eq!(v["seven_day"]["percent"], 74.0, "{v}");

    let v = t
        .ok("PUT", "/v1/usage", None, Some(reading(3, 20.0, 75.0)))
        .await;
    assert_eq!(v["seven_day"]["percent"], 75.0, "{v}");
    let got = t.ok("GET", "/v1/usage", None, None).await;
    assert_eq!(got, v);

    // A reading may leave out a window, but needs its read time.
    let v = t
        .ok(
            "PUT",
            "/v1/usage",
            None,
            Some(json!({ "read_at": at(4), "seven_day": { "percent": 76.5 } })),
        )
        .await;
    assert!(v.get("five_hour").is_none(), "{v}");
    assert_eq!(v["seven_day"]["percent"], 76.5);
}

#[tokio::test]
async fn usage_reports_are_validated() {
    let t = T::new();
    for body in [
        reading(0, -1.0, 10.0),
        reading(0, 10.0, 1000.5),
        // Further ahead of the server's clock than the allowed skew.
        reading(6, 10.0, 10.0),
        // Stale already: the device's clock is behind.
        reading(-31, 10.0, 10.0),
        // No window: it would release every board the last reading holds.
        json!({ "read_at": at(0) }),
        json!({ "seven_day": { "percent": 10.0 } }),
    ] {
        let (code, err, v) = t.fail("PUT", "/v1/usage", None, Some(body)).await;
        assert!(
            (code, err.as_str()) == (400, "invalid") || code == 422,
            "{v}"
        );
    }
    // A small skew is fine.
    t.ok("PUT", "/v1/usage", None, Some(reading(4, 10.0, 10.0)))
        .await;

    // The reading names the device that sent it: here the user's device.
    let (s, v) = t
        .as_user("PUT", "/v1/usage", Some(reading(5, 10.0, 11.0)))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["device"], "phone");
    let (s, v) = t.as_user("GET", "/v1/usage", None).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["seven_day"]["percent"], 11.0);
}

#[tokio::test]
async fn only_the_user_raises_usage_stop_at_and_anyone_lowers_it() {
    let t = T::new();
    let board = t.board("factory", &[]).await;
    assert_eq!(board["usage_stop_at"], 90);

    for n in [0, 101] {
        let (code, err, v) = t
            .fail(
                "PATCH",
                "/v1/boards/factory",
                None,
                Some(json!({ "usage_stop_at": n })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");
        assert!(
            v["next"].as_str().unwrap().contains("between 1 and 100"),
            "{v}"
        );
    }

    let v = t
        .ok(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "usage_stop_at": 60 })),
        )
        .await;
    assert_eq!(v["usage_stop_at"], 60);
    let page = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let last = page["events"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(last["payload"]["fields"], json!(["usage_stop_at"]));

    let (code, err, v) = t
        .fail(
            "PATCH",
            "/v1/boards/factory",
            None,
            Some(json!({ "usage_stop_at": 70 })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "usage_stop_at": 95 })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["usage_stop_at"], 95);
}

#[tokio::test]
async fn snapshots_show_the_usage_and_say_to_stop_while_it_is_over() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;

    // No reading yet: no line.
    assert_eq!(usage_line(&snapshot(&t, "kind=full").await), None);

    t.ok("PUT", "/v1/usage", None, Some(reading(0, 12.4, 74.9)))
        .await;
    t.advance(TimeDelta::minutes(3));
    let full = snapshot(&t, "kind=full").await;
    assert_eq!(
        usage_line(&full),
        Some("usage: 5h 12% · week 74% · this board starts no new task at 90%"),
        "{full}"
    );
    // Under the stop, deltas and alerts stay quiet.
    assert_eq!(snapshot(&t, "kind=delta").await, "");
    assert_eq!(snapshot(&t, "kind=alerts").await, "");

    // Over the stop: full snapshots and deltas carry the line, with what to do and when it
    // resets. Alerts, which come with tool calls under the smallest cap, never do.
    t.ok("PUT", "/v1/usage", None, Some(reading(3, 20.0, 92.0)))
        .await;
    let over = format!(
        "usage: week 92% >= this board's stop at 90% -> usage is high: start no new task or \
         child thread; finish or park the tasks in doing. The week window resets {}.",
        (start() + TimeDelta::minutes(3 + 3 * 24 * 60)).format("%Y-%m-%d %H:%MZ")
    );
    for kind in ["full", "delta"] {
        let snap = snapshot(&t, &format!("kind={kind}")).await;
        assert_eq!(usage_line(&snap), Some(over.as_str()), "{kind}:\n{snap}");
    }
    assert_eq!(snapshot(&t, "kind=alerts").await, "");
    let yaml = snapshot(&t, "kind=full&format=yaml").await;
    assert!(
        yaml.contains("usage:\n  five_hour: 20\n  week: 92\n"),
        "{yaml}"
    );
    assert!(
        yaml.contains("  stop_at: 90\n  over:\n    window: week\n    percent: 92\n"),
        "{yaml}"
    );

    // The board's own stop decides: a board that may use more is not held.
    t.as_user(
        "PATCH",
        "/v1/boards/factory",
        Some(json!({ "usage_stop_at": 95 })),
    )
    .await;
    let full = snapshot(&t, "kind=full").await;
    assert!(
        usage_line(&full)
            .unwrap()
            .ends_with("starts no new task at 95%"),
        "{full}"
    );
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "usage_stop_at": 90 })),
    )
    .await;

    // A stale reading holds nothing: the line clears from deltas, and marks `stale` without
    // volatile relative-minute drift in full snapshots.
    t.advance(TimeDelta::minutes(31));
    let full = snapshot(&t, "kind=full").await;
    assert!(
        usage_line(&full).unwrap().contains("stale")
            && !usage_line(&full).unwrap().contains("31m ago"),
        "{full}"
    );
    assert_eq!(usage_line(&snapshot(&t, "kind=delta").await), None);

    // A fresh reading under the stop clears it too.
    t.ok("PUT", "/v1/usage", None, Some(reading(34, 99.0, 10.0)))
        .await;
    assert!(usage_line(&snapshot(&t, "kind=delta").await).is_some());
    t.ok("PUT", "/v1/usage", None, Some(reading(35, 1.0, 10.0)))
        .await;
    assert_eq!(usage_line(&snapshot(&t, "kind=delta").await), None);
}

#[tokio::test]
async fn a_window_past_its_reset_is_not_over() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(json!({
            "five_hour": { "percent": 99.0, "resets_at": at(10) },
            "read_at": at(0),
        })),
    )
    .await;
    let snap = snapshot(&t, "kind=delta").await;
    assert!(
        usage_line(&snap).unwrap().starts_with("usage: 5h 99% >="),
        "{snap}"
    );
    t.advance(TimeDelta::minutes(11));
    assert_eq!(usage_line(&snapshot(&t, "kind=delta").await), None);
}

/// A report read `minutes` after the start with only a weekly window that resets
/// `reset` minutes after the start.
fn week_reading(minutes: i64, week: f64, reset: i64) -> Value {
    json!({
        "seven_day": { "percent": week, "resets_at": at(reset) },
        "read_at": at(minutes),
    })
}

fn you_line(snapshot: &str) -> Option<&str> {
    snapshot.lines().find(|l| l.starts_with("you: "))
}

#[tokio::test]
async fn only_the_user_lowers_the_usage_reserve_or_turns_it_off() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    let reserve = |r: Value| Some(json!({ "reserve": r }));
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", Some(ME), None).await,
        json!({ "reserve": null })
    );
    // Anyone turns it on or raises it.
    t.ok("PUT", "/v1/usage/reserve", Some(ME), reserve(json!(5.5)))
        .await;
    t.ok("PUT", "/v1/usage/reserve", Some(ME), reserve(json!(6.0)))
        .await;
    for r in [json!(5.5), Value::Null] {
        let (code, err, v) = t
            .fail("PUT", "/v1/usage/reserve", Some(ME), reserve(r))
            .await;
        assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");
    }
    for r in [json!(-1.0), json!(100.0)] {
        let (code, _, v) = t
            .fail("PUT", "/v1/usage/reserve", Some(ME), reserve(r))
            .await;
        assert_eq!(code, 400, "{v}");
    }
    // A missing field is refused, not read as off.
    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserv": 6.0 })))
        .await;
    assert!(s.is_client_error(), "{v}");
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", Some(ME), None).await,
        json!({ "reserve": 6.0 })
    );
    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", reserve(json!(5.5)))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", Some(ME), None).await,
        json!({ "reserve": 5.5 })
    );
    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", reserve(Value::Null))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v, json!({ "reserve": null }));
}

#[tokio::test]
async fn the_reserve_paces_each_day_and_the_hard_line_holds_working_agents() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.register("t3:other", Some(REPO), None).await;
    t.board("factory", &[REPO]).await;
    // The other agent coordinated a board that is closed now.
    t.board("old", &[REPO]).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/old",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    t.ok(
        "POST",
        "/v1/boards/old/coordinator",
        Some("t3:other"),
        Some(json!({ "device": "mac", "agent": "t3:other" })),
    )
    .await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/old",
            Some(json!({ "status": "closed" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "parallel_tasks": 3, "autopilot": true })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    t.ok(
        "POST",
        "/v1/boards/factory/coordinator",
        Some(ME),
        Some(json!({ "device": "mac", "agent": ME })),
    )
    .await;
    // Three pace days to the reset: this one began 12 hours before the start.
    let reset = (2 * 24 + 12) * 60;
    t.ok("PUT", "/v1/usage", None, Some(week_reading(0, 80.0, reset)))
        .await;
    let full = snapshot(&t, "kind=full").await;
    assert!(!usage_line(&full).unwrap().contains("pace"), "off: {full}");

    t.ok(
        "PUT",
        "/v1/usage/reserve",
        Some(ME),
        Some(json!({ "reserve": 5.5 })),
    )
    .await;
    // The day's line: 80 + (94.5 - 80) / 3.
    let pace = t.ok("GET", "/v1/usage", None, None).await["pace"].clone();
    assert_eq!(pace["anchor"], 80.0);
    assert_eq!(pace["day_start"], at(-12 * 60));
    assert!(
        (pace["line"].as_f64().unwrap() - 84.833).abs() < 0.001,
        "{pace}"
    );
    assert_eq!(pace["projected"], 80.0, "no burn rate yet");
    let full = snapshot(&t, "kind=full").await;
    assert!(
        usage_line(&full).unwrap().ends_with(
            "pace: today to 84.8% (allows 4.8), projected 80%, up to 3 tasks at once, \
             reserve 5.5%"
        ),
        "{full}"
    );
    assert!(
        you_line(&full)
            .unwrap()
            .ends_with("coordinator, up to 3 tasks at once"),
        "{full}"
    );

    // 2.5 points in 15 minutes projects 83.3 in 5 more: within 2 points, one at a time.
    // The reset time moved by a fraction of a second: the same day, the same anchor.
    t.advance(TimeDelta::minutes(15));
    let mut reading = week_reading(15, 82.5, reset);
    reading["seven_day"]["resets_at"] = json!(
        (start() + TimeDelta::minutes(reset) + TimeDelta::milliseconds(400))
            .to_rfc3339_opts(SecondsFormat::Millis, true)
    );
    t.ok("PUT", "/v1/usage", None, Some(reading)).await;
    let pace = t.ok("GET", "/v1/usage", None, None).await["pace"].clone();
    assert_eq!(pace["anchor"], 80.0, "{pace}");
    let full = snapshot(&t, "kind=full").await;
    assert!(
        usage_line(&full)
            .unwrap()
            .contains("projected 83.3%, one task at a time"),
        "{full}"
    );
    assert!(
        you_line(&full)
            .unwrap()
            .ends_with("coordinator, one task at a time"),
        "{full}"
    );

    // Projected past the line: no new task, said in deltas too.
    t.advance(TimeDelta::minutes(15));
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(week_reading(30, 84.5, reset)),
    )
    .await;
    let stop = "usage: week projected 85.3% >= today's line 84.8% -> today's share of the \
                weekly usage is spent";
    for kind in ["full", "delta"] {
        let snap = snapshot(&t, &format!("kind={kind}")).await;
        assert!(
            usage_line(&snap).unwrap().starts_with(stop),
            "{kind}: {snap}"
        );
    }
    let full = snapshot(&t, "kind=full").await;
    assert!(
        you_line(&full)
            .unwrap()
            .ends_with("coordinator, no new task while the pace is 0"),
        "{full}"
    );

    // The next day re-anchors at its first reading: 84.6 + (94.5 - 84.6) / 2.
    t.advance(TimeDelta::minutes(12 * 60 - 25));
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(week_reading(12 * 60 + 5, 84.6, reset)),
    )
    .await;
    let pace = t.ok("GET", "/v1/usage", None, None).await["pace"].clone();
    assert_eq!(pace["day_start"], at(12 * 60));
    assert!(
        (pace["line"].as_f64().unwrap() - 89.55).abs() < 0.001,
        "{pace}"
    );
    assert_eq!(pace["projected"], 84.6, "older readings are dropped");

    // The hard line: agents working for a board halt; others do not.
    let id = t.task(ME, "factory", "Work").await;
    assert!(t.claim(ME, &id).await.0.is_success());
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(week_reading(12 * 60 + 10, 94.5, reset)),
    )
    .await;
    let snap = t
        .ok("GET", "/v1/snapshot?kind=alerts", Some(ME), None)
        .await;
    assert_eq!(snap["held_by"], json!(["factory"]), "{snap}");
    assert_eq!(snap["held_for_usage"], true);
    assert_eq!(snap["held_since"], at(12 * 60 + 10));
    assert!(
        snap["text"].as_str().unwrap().contains(
            "hold: factory: weekly usage 94.5% reached 94.5% (the user keeps 5.5% in reserve) \
             -> the weekly usage reached the user's reserve. If the user's own message in this \
             turn asks you to go on, such as \"continue\" or \"retry\", do that work: the hold \
             does not stop it. In every other turn, such as a wake-up or a child's report, \
             stop: end this turn now, and start no task, child thread or wake-up.\n"
        ),
        "{snap}"
    );
    let other = t
        .ok("GET", "/v1/snapshot?kind=alerts", Some("t3:other"), None)
        .await;
    assert_eq!(other["held_by"], Value::Null, "{other}");
    // A later reading keeps the time the line was reached.
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(week_reading(12 * 60 + 11, 95.0, reset)),
    )
    .await;
    let snap = t
        .ok("GET", "/v1/snapshot?kind=alerts", Some(ME), None)
        .await;
    assert_eq!(snap["held_since"], at(12 * 60 + 10));

    // A pause after the line dates the hold from the pause, so it ends turns begun since.
    t.advance(TimeDelta::minutes(2));
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "status": "paused" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let snap = t
        .ok("GET", "/v1/snapshot?kind=alerts", Some(ME), None)
        .await;
    assert_eq!(snap["held_since"], at(12 * 60 + 12), "{snap}");
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "status": "active" })),
        )
        .await;
    assert!(s.is_success(), "{v}");

    // The user lowers the reserve: the hold ends.
    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 4.0 })))
        .await;
    assert!(s.is_success(), "{v}");
    let snap = t
        .ok("GET", "/v1/snapshot?kind=alerts", Some(ME), None)
        .await;
    assert_eq!(snap["held_by"], Value::Null, "{snap}");
    assert!(snap.get("held_for_usage").is_none(), "{snap}");
}

#[tokio::test]
async fn the_usage_holds_and_stops_only_claude_agents() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.set_parallel_tasks("factory", 3).await;
    let others = ["opencode:ses_1", "codex:c1"];
    t.register(ME, Some(REPO), None).await;
    t.register_as(others[0], "opencode", Some(REPO), None).await;
    t.register_as(others[1], "codex", Some(REPO), None).await;
    for agent in [ME].iter().chain(&others) {
        let id = t.task(agent, "factory", "Work").await;
        assert!(t.claim(agent, &id).await.0.is_success());
    }
    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 5.5 })))
        .await;
    assert!(s.is_success(), "{v}");
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(week_reading(0, 95.0, 3 * 24 * 60)),
    )
    .await;

    let t = &t;
    let full = |agent: &'static str| async move {
        t.ok("GET", "/v1/snapshot?kind=full", Some(agent), None)
            .await
    };
    let claude = full(ME).await;
    assert_eq!(claude["held_by"], json!(["factory"]), "{claude}");
    assert_eq!(claude["held_for_usage"], true);
    assert!(
        usage_line(claude["text"].as_str().unwrap()).is_some(),
        "{claude}"
    );
    for agent in others {
        let snap = full(agent).await;
        assert_eq!(snap["held_by"], Value::Null, "{agent}: {snap}");
        let text = snap["text"].as_str().unwrap();
        assert!(!text.contains("hold:"), "{agent}: {text}");
        assert_eq!(usage_line(text), None, "{agent}: {text}");
    }

    // A paused board still holds every runtime.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "status": "paused" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    for agent in others {
        let snap = full(agent).await;
        assert_eq!(snap["held_by"], json!(["factory"]), "{agent}: {snap}");
        assert_eq!(snap["held_for_usage"], Value::Null, "{agent}: {snap}");
    }
}

#[tokio::test]
async fn usage_buckets_isolate_providers_and_alias_legacy_anthropic_default() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;

    // Empty at start.
    assert_eq!(
        t.ok("GET", "/v1/usage/buckets", None, None).await,
        json!([])
    );

    // Invalid bucket keys are rejected.
    for path in [
        "/v1/usage/Anthropic/default",
        "/v1/usage/anthropic/-bad",
        "/v1/usage/antigravity/bad$acct",
    ] {
        let (code, err, v) = t
            .fail("PUT", path, None, Some(reading(0, 10.0, 20.0)))
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{path}: {v}");
    }

    // Reserve can be set on a bucket before any reading arrives; lowering is user-only.
    let res = t
        .ok(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(ME),
            Some(json!({ "reserve": 10.0 })),
        )
        .await;
    assert_eq!(res["provider"], "antigravity");
    assert_eq!(res["account"], "default");
    assert_eq!(res["reserve"], 10.0);
    assert!(res.get("read_at").is_none());

    let (code, err, v) = t
        .fail(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(ME),
            Some(json!({ "reserve": 5.0 })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");
    let (code, err, v) = t
        .fail(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(ME),
            Some(json!({ "reserve": null })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // Reporting a reading preserves the pre-set reserve and computes pace for that bucket.
    let ag = t
        .ok(
            "PUT",
            "/v1/usage/antigravity/default",
            None,
            Some(reading(0, 15.0, 60.0)),
        )
        .await;
    assert_eq!(ag["provider"], "antigravity");
    assert_eq!(ag["device"], "mac");
    assert_eq!(ag["reserve"], 10.0);
    assert_eq!(ag["seven_day"]["percent"], 60.0);
    assert_eq!(ag["pace"]["reserve"], 10.0);

    // Legacy GET /v1/usage is still null: antigravity bucket does not leak into anthropic:default.
    assert_eq!(t.ok("GET", "/v1/usage", None, None).await, Value::Null);

    // Reporting to anthropic/default is visible on legacy GET /v1/usage, and vice versa.
    let ant = t
        .ok(
            "PUT",
            "/v1/usage/anthropic/default",
            None,
            Some(reading(1, 25.0, 50.0)),
        )
        .await;
    assert_eq!(ant["seven_day"]["percent"], 50.0);
    let legacy = t.ok("GET", "/v1/usage", None, None).await;
    assert_eq!(legacy["seven_day"]["percent"], 50.0);
    assert_eq!(legacy["device"], "mac");

    // Legacy PUT /v1/usage/reserve aliases anthropic/default reserve.
    t.ok(
        "PUT",
        "/v1/usage/reserve",
        Some(ME),
        Some(json!({ "reserve": 7.5 })),
    )
    .await;
    // User lowers antigravity/default reserve without affecting anthropic/default.
    let (s, lowered) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": 4.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{lowered}");
    assert_eq!(lowered["reserve"], 4.0);
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", None, None).await,
        json!({ "reserve": 7.5 })
    );

    // GET /v1/usage/buckets lists both buckets sorted by (provider, account).
    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    let list = buckets.as_array().unwrap();
    assert_eq!(list.len(), 2, "{buckets}");
    assert_eq!(
        (
            &list[0]["provider"],
            &list[0]["account"],
            &list[0]["reserve"]
        ),
        (&json!("anthropic"), &json!("default"), &json!(7.5))
    );
    assert_eq!(
        (
            &list[1]["provider"],
            &list[1]["account"],
            &list[1]["reserve"]
        ),
        (&json!("antigravity"), &json!("default"), &json!(4.0))
    );

    // Clearing a reserve on a bucket with no reading deletes the empty row instead of
    // leaving a ghost entry in GET /v1/usage/buckets.
    t.ok(
        "PUT",
        "/v1/usage/openai/temp/reserve",
        Some(ME),
        Some(json!({ "reserve": 15.0 })),
    )
    .await;
    assert_eq!(
        t.ok("GET", "/v1/usage/buckets", None, None)
            .await
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let (s, cleared) = t
        .as_user(
            "PUT",
            "/v1/usage/openai/temp/reserve",
            Some(json!({ "reserve": null })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{cleared}");
    assert!(cleared.get("reserve").is_none());
    let after = t.ok("GET", "/v1/usage/buckets", None, None).await;
    assert_eq!(after.as_array().unwrap().len(), 2, "{after}");
}

#[tokio::test]
async fn new_provider_buckets_inherit_legacy_reserve_and_backfill_null_reserves() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    let reset = 3 * 24 * 60;

    // 1. Report an openai/default reading BEFORE any reserve exists -> reserve is None, pace is None.
    let pre = t
        .ok(
            "PUT",
            "/v1/usage/openai/default",
            None,
            Some(week_reading(0, 96.0, reset)),
        )
        .await;
    assert!(pre.get("reserve").is_none(), "{pre}");
    assert!(pre.get("pace").is_none(), "{pre}");

    // 2. User sets legacy reserve via PUT /v1/usage/reserve (5.0%).
    //    Existing openai/default bucket (reserve_pct IS NULL) is backfilled and computes pace + hard_since.
    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 5.0 })))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["reserve"], 5.0);

    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    let openai = buckets
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["provider"] == "openai" && b["account"] == "default")
        .expect("openai bucket present");
    assert_eq!(openai["reserve"], 5.0, "{openai}");
    assert_eq!(openai["pace"]["reserve"], 5.0, "{openai}");
    assert!(
        openai["pace"]["hard_since"].is_string(),
        "96% >= 95% hard line must set hard_since after backfill: {openai}"
    );

    // 3. Brand-new antigravity/default bucket inherits legacy 5.0% reserve on its very first reading.
    let ag = t
        .ok(
            "PUT",
            "/v1/usage/antigravity/default",
            None,
            Some(week_reading(1, 50.0, reset)),
        )
        .await;
    assert_eq!(ag["provider"], "antigravity");
    assert_eq!(ag["account"], "default");
    assert_eq!(ag["reserve"], 5.0, "{ag}");
    assert_eq!(ag["pace"]["reserve"], 5.0, "{ag}");
    assert!(ag["pace"]["line"].is_number(), "{ag}");

    // 4. An explicit per-bucket reserve on antigravity/default is NOT overwritten by later legacy reserve updates.
    let (s, custom) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": 12.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{custom}");
    let (s, _) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 8.0 })))
        .await;
    assert_eq!(s.as_u16(), 200);
    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    let ag_after = buckets
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["provider"] == "antigravity" && b["account"] == "default")
        .unwrap();
    assert_eq!(
        ag_after["reserve"], 12.0,
        "explicit per-bucket reserve must not be overwritten by legacy reserve update: {ag_after}"
    );

    // 5. Explicitly turning OFF pace on antigravity/default (`reserve = null`) is NOT undone
    //    by a subsequent legacy PUT /v1/usage/reserve update.
    let (s, disabled) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": null })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{disabled}");
    assert!(disabled.get("reserve").is_none(), "{disabled}");
    let (s, _) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 9.0 })))
        .await;
    assert_eq!(s.as_u16(), 200);
    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    let ag_disabled = buckets
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["provider"] == "antigravity" && b["account"] == "default")
        .unwrap();
    assert!(
        ag_disabled.get("reserve").is_none(),
        "explicitly cleared per-bucket reserve must stay null after legacy reserve update: {ag_disabled}"
    );
}

#[tokio::test]
async fn stale_hard_reserve_snapshot_names_weekly_reset_after_pace_day_passes() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "usage_stop_at": 99 })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 5.0 })))
        .await;
    assert!(s.is_success(), "{v}");

    // 3 days until weekly reset; reading hits hard reserve (95.5% >= 95.0%).
    let reset = 3 * 24 * 60;
    t.ok("PUT", "/v1/usage", None, Some(week_reading(0, 95.5, reset)))
        .await;

    // Advance 30 hours: reading is stale AND past Day 1's next_day, still before weekly reset.
    t.advance(TimeDelta::hours(30));
    let full = snapshot(&t, "kind=full").await;
    let line = usage_line(&full).expect("usage line present");
    assert!(
        line.contains("hard line 95% (reserve 5%)"),
        "expected hard-line message: {line}"
    );
    assert!(
        line.contains("The week window resets"),
        "expected weekly reset timestamp instead of past pace day: {line}"
    );
    assert!(
        !line.contains("next day's share starts"),
        "must not print a past next_day timestamp: {line}"
    );
}

async fn approved_reserve(t: &T, agent: Option<&str>, body: Value) -> (u16, Value) {
    let bearer = format!("Bearer {}", t.user_token);
    let mut headers = vec![("authorization", bearer.as_str())];
    if let Some(agent) = agent {
        headers.push(("x-board-agent", agent));
    }
    let (s, v) = t
        .send("POST", "/v1/usage/approved", &headers, Some(body))
        .await;
    (s.as_u16(), v)
}

async fn reserve_events(t: &T) -> Vec<Value> {
    let page = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    page["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "usage_reserve_updated")
        .cloned()
        .collect()
}

#[tokio::test]
async fn approved_usage_reserve_applies_lowering_records_words_and_expires_on_sweep() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    let reset = 3 * 24 * 60;
    t.ok("PUT", "/v1/usage", None, Some(week_reading(0, 96.0, reset)))
        .await;
    t.ok(
        "PUT",
        "/v1/usage/reserve",
        Some(ME),
        Some(json!({ "reserve": 5.5 })),
    )
    .await;
    let initial = t.ok("GET", "/v1/usage", None, None).await;
    assert!(
        initial["pace"]["hard_since"].is_string(),
        "96% >= 94.5% sets hard_since: {initial}"
    );

    // Lowering with a device token is refused and points to `board approved usage`.
    let (code, err, v) = t
        .fail(
            "PUT",
            "/v1/usage/reserve",
            Some(ME),
            Some(json!({ "reserve": null })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains("board approved usage --provider anthropic --account default"),
        "{v}"
    );

    // POST /v1/usage/approved requires the user login, a registered agent, valid said/reserve/until.
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/usage/approved",
            Some(ME),
            Some(json!({ "said": "turn it off", "reserve": null })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    let (s, v) = approved_reserve(&t, None, json!({ "said": "off", "reserve": null })).await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    let (s, v) = approved_reserve(
        &t,
        Some("t3:unknown"),
        json!({ "said": "off", "reserve": null }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (404, Some("not_found")), "{v}");

    for bad in [
        json!({ "said": " ", "reserve": null }),
        json!({ "said": "x".repeat(501), "reserve": null }),
        json!({ "said": "off" }),
        json!({ "said": "off", "reserve": 100.0 }),
        json!({ "said": "off", "reserve": null, "until": at(0) }),
        json!({ "said": "off", "reserve": null, "extra": true }),
    ] {
        let (s, v) = approved_reserve(&t, Some(ME), bad.clone()).await;
        assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{bad} {v}");
    }

    // Apply timed approved reserve turn-off until +60m.
    let (s, res) = approved_reserve(
        &t,
        Some(ME),
        json!({
            "said": "turn off reserve until weekly reset",
            "reserve": null,
            "until": at(60),
        }),
    )
    .await;
    assert_eq!(s, 200, "{res}");
    assert_eq!(
        res,
        json!({ "reserve": null, "until": at(60), "previous": 5.5 })
    );
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", None, None).await,
        json!({ "reserve": null, "until": at(60), "previous": 5.5 })
    );
    let usage = t.ok("GET", "/v1/usage", None, None).await;
    assert!(usage.get("pace").is_none(), "{usage}");
    assert_eq!(usage["reserve_until"], at(60));
    assert_eq!(usage["reserve_prev"], 5.5);

    let evs = reserve_events(&t).await;
    let ev = evs.last().unwrap();
    assert_eq!(ev["actor"], ME);
    assert!(ev["board"].is_null());
    assert_eq!(
        ev["payload"],
        json!({
            "provider": "anthropic",
            "account": "default",
            "from": 5.5,
            "to": null,
            "by_user": true,
            "until": at(60),
            "previous": 5.5,
            "approved": "said",
            "said": "turn off reserve until weekly reset",
            "device": "phone",
        })
    );

    // Repeating the same approved call still records its event.
    let count_before = evs.len();
    let (s, _) = approved_reserve(
        &t,
        Some(ME),
        json!({
            "said": "turn off reserve until weekly reset",
            "reserve": null,
            "until": at(60),
        }),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(reserve_events(&t).await.len(), count_before + 1);

    // Before expiry (+30m): sweep changes nothing.
    t.advance(TimeDelta::minutes(30));
    let swept = t
        .state
        .write(crate::ops::usage::sweep_expired_reserves)
        .await
        .unwrap();
    assert_eq!(swept, 0);

    // At +60m: sweep restores 5.5%, recomputes hard_since, clears timer, and writes event.
    t.advance(TimeDelta::minutes(30));
    let swept = t
        .state
        .write(crate::ops::usage::sweep_expired_reserves)
        .await
        .unwrap();
    assert_eq!(swept, 1);
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", None, None).await,
        json!({ "reserve": 5.5 })
    );
    let restored = t.ok("GET", "/v1/usage", None, None).await;
    assert_eq!(restored["pace"]["reserve"], 5.5);
    assert!(
        restored["pace"]["hard_since"].is_string(),
        "restoring 5.5% with 96% weekly use recomputes hard_since: {restored}"
    );
    assert!(restored.get("reserve_until").is_none(), "{restored}");
    assert!(restored.get("reserve_prev").is_none(), "{restored}");

    let evs = reserve_events(&t).await;
    let ev = evs.last().unwrap();
    assert_eq!(ev["actor"], "server", "{ev}");
    assert_eq!(
        ev["payload"],
        json!({
            "provider": "anthropic",
            "account": "default",
            "from": null,
            "to": 5.5,
            "until": at(60),
            "expired": true,
        })
    );
}

#[tokio::test]
async fn timed_reserve_without_reading_preserves_baseline_and_cleans_up_ghost_rows() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;

    // 1. Set 5.5% with no reading yet, then temporarily turn off until +60m: row must stay!
    let (s, _) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 5.5 })))
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, off) = t
        .as_user(
            "PUT",
            "/v1/usage/reserve",
            Some(json!({ "reserve": null, "until": at(60) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{off}");
    assert_eq!(
        off,
        json!({ "reserve": null, "until": at(60), "previous": 5.5 })
    );

    // Extending to 2.0% until +120m keeps the original 5.5% baseline.
    let (s, ext) = t
        .as_user(
            "PUT",
            "/v1/usage/reserve",
            Some(json!({ "reserve": 2.0, "until": at(120) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ext}");
    assert_eq!(
        ext,
        json!({ "reserve": 2.0, "until": at(120), "previous": 5.5 })
    );
    t.advance(TimeDelta::minutes(120));
    let swept = t
        .state
        .write(crate::ops::usage::sweep_expired_reserves)
        .await
        .unwrap();
    assert_eq!(swept, 1);
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", None, None).await,
        json!({ "reserve": 5.5 })
    );

    // 2. Temporarily turn on reserve on a bucket with no reading (None -> 10.0 until +180m),
    //    then sweep restores None and deletes the empty ghost row.
    t.ok(
        "PUT",
        "/v1/usage/openai/temp/reserve",
        Some(ME),
        Some(json!({ "reserve": 10.0, "until": at(180) })),
    )
    .await;
    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    let temp = buckets
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["provider"] == "openai" && b["account"] == "temp")
        .expect("temp bucket exists while timed");
    assert_eq!(temp["reserve"], 10.0);
    assert_eq!(temp["reserve_until"], at(180));
    assert!(temp.get("reserve_prev").is_none());

    t.advance(TimeDelta::minutes(60));
    let swept = t
        .state
        .write(crate::ops::usage::sweep_expired_reserves)
        .await
        .unwrap();
    assert_eq!(swept, 1);
    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    assert!(
        !buckets
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b["provider"] == "openai" && b["account"] == "temp"),
        "empty ghost bucket removed on revert to null: {buckets}"
    );

    // 3. Non-user agents cannot make a timed reserve lowering/disable permanent or extend its
    //    expiry below the user's baseline (5.5%), though they may restore back to >= 5.5%.
    let (s, _) = t
        .as_user(
            "PUT",
            "/v1/usage/reserve",
            Some(json!({ "reserve": null, "until": at(240) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    for forbidden_body in [
        json!({ "reserve": null }),
        json!({ "reserve": 2.0 }),
        json!({ "reserve": null, "until": at(300) }),
        json!({ "reserve": 2.0, "until": at(300) }),
    ] {
        let (code, err, v) = t
            .fail(
                "PUT",
                "/v1/usage/reserve",
                Some(ME),
                Some(forbidden_body.clone()),
            )
            .await;
        assert_eq!(
            (code, err.as_str()),
            (403, "forbidden"),
            "{forbidden_body} {v}"
        );
    }
    let restored = t
        .ok(
            "PUT",
            "/v1/usage/reserve",
            Some(ME),
            Some(json!({ "reserve": 5.5 })),
        )
        .await;
    assert_eq!(restored, json!({ "reserve": 5.5 }));

    // 4. Timed legacy reserve overrides do not backfill onto other NULL-reserve buckets, and
    //    raising from a temporarily-off legacy reserve does not backfill either.
    t.ok(
        "PUT",
        "/v1/usage/openai/default",
        None,
        Some(week_reading(180, 20.0, 3 * 24 * 60)),
    )
    .await;
    let (s, _) = t
        .as_user(
            "PUT",
            "/v1/usage/openai/default/reserve",
            Some(json!({ "reserve": null })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    // Temporarily disable legacy, then raise to 2.0% while still timed -> openai stays off.
    let (s, _) = t
        .as_user(
            "PUT",
            "/v1/usage/reserve",
            Some(json!({ "reserve": null, "until": at(300) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, _) = t
        .as_user(
            "PUT",
            "/v1/usage/reserve",
            Some(json!({ "reserve": 2.0, "until": at(300) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    // Also test legacy permanently off -> timed 10.0% -> openai stays off.
    let (s, _) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": null })))
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, _) = t
        .as_user(
            "PUT",
            "/v1/usage/reserve",
            Some(json!({ "reserve": 10.0, "until": at(360) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    let openai = buckets
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["provider"] == "openai" && b["account"] == "default")
        .unwrap();
    assert!(
        openai.get("reserve").is_none(),
        "timed legacy reserve must not backfill non-legacy buckets: {openai}"
    );

    // 5. A brand-new non-legacy bucket reporting while legacy has an active timed override
    //    inherits the legacy permanent baseline, not the temporary override.
    //    (Legacy is currently baseline=None with temporary 10.0% until +360m.)
    let fresh_none = t
        .ok(
            "PUT",
            "/v1/usage/antigravity/temp1",
            None,
            Some(week_reading(180, 30.0, 3 * 24 * 60)),
        )
        .await;
    assert!(
        fresh_none.get("reserve").is_none(),
        "must inherit legacy permanent baseline (None), not temporary 10%: {fresh_none}"
    );
    //    Now legacy has baseline=5.5% temporarily disabled until +420m -> new bucket inherits 5.5%.
    let (s, _) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 5.5 })))
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, _) = t
        .as_user(
            "PUT",
            "/v1/usage/reserve",
            Some(json!({ "reserve": null, "until": at(420) })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let fresh_base = t
        .ok(
            "PUT",
            "/v1/usage/antigravity/temp2",
            None,
            Some(week_reading(181, 30.0, 3 * 24 * 60)),
        )
        .await;
    assert_eq!(
        fresh_base["reserve"], 5.5,
        "must inherit legacy permanent baseline (5.5), not temporary null: {fresh_base}"
    );

    // 6. A non-user 403 on a non-legacy bucket directs callers to `board approved usage` with
    //    the target `--provider` and `--account`.
    let (code, err, v) = t
        .fail(
            "PUT",
            "/v1/usage/antigravity/temp2/reserve",
            Some(ME),
            Some(json!({ "reserve": null })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains("board approved usage --provider antigravity --account temp2"),
        "non-legacy bucket hint must point to `board approved usage` with bucket flags: {v}"
    );
}

#[tokio::test]
async fn per_runtime_snapshots_isolate_antigravity_and_fresh_boundary_crossing_lifts() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "usage_stop_at": 99, "parallel_tasks": 2 })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let ag = "t3:ag-agent";
    t.register(ME, Some(REPO), None).await;
    t.register_as(ag, "antigravity", Some(REPO), None).await;
    for agent in [ME, ag] {
        let id = t.task(agent, "factory", "Work").await;
        assert!(t.claim(agent, &id).await.0.is_success());
    }

    // Set reserve on antigravity/default only (leave anthropic/default empty).
    let (s, v) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": 5.0 })),
        )
        .await;
    assert!(s.is_success(), "{v}");

    // 2 days + 10m until reset => pace day starts 23h50m before t0, next_day is t0 + 10m.
    let reset = 2 * 24 * 60 + 10;
    // Anchor at 0.0% => line = 95 / 3 = 31.67%.
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(week_reading(0, 0.0, reset)),
    )
    .await;
    // Reading at +8m (2m before next_day): 40.0% breaches soft daily line (31.67%), below hard (95%).
    t.advance(TimeDelta::minutes(8));
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(week_reading(8, 40.0, reset)),
    )
    .await;

    // Antigravity agent sees the soft pace hold; Claude agent sees no usage line at all.
    let ag_full = t.ok("GET", "/v1/snapshot?kind=full", Some(ag), None).await;
    let ag_line = usage_line(ag_full["text"].as_str().unwrap()).expect("antigravity usage line");
    assert!(
        ag_line.contains("today's share of the weekly usage is spent"),
        "expected antigravity pace hold: {ag_line}"
    );
    let claude_full = t.ok("GET", "/v1/snapshot?kind=full", Some(ME), None).await;
    assert_eq!(
        usage_line(claude_full["text"].as_str().unwrap()),
        None,
        "claude must not see antigravity usage bucket"
    );

    // Advance 3m to t0 + 11m (1m past next_day, reading is only 3m old so still fresh!):
    // soft pace hold must lift immediately without waiting for a post-boundary reading.
    t.advance(TimeDelta::minutes(3));
    let ag_after = t.ok("GET", "/v1/snapshot?kind=full", Some(ag), None).await;
    let ag_after_line =
        usage_line(ag_after["text"].as_str().unwrap()).expect("antigravity usage line");
    assert!(
        !ag_after_line.contains("today's share of the weekly usage is spent"),
        "fresh reading past next_day must lift soft pace hold: {ag_after_line}"
    );

    // Now breach the hard reserve (96.0% >= 95.0%) 2m before the NEXT day boundary (t0 + 24h + 10m).
    t.advance(TimeDelta::hours(24) - TimeDelta::minutes(3)); // now t0 + 24h + 8m
    let hard_at = 24 * 60 + 8;
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(week_reading(hard_at, 96.0, reset)),
    )
    .await;
    // Advance 3m past next_day (still fresh, 3m old): Antigravity stays held by hard reserve,
    // snapshot names weekly reset instead of a past next_day, and Claude stays unaffected.
    t.advance(TimeDelta::minutes(3));
    let ag_hard = t.ok("GET", "/v1/snapshot?kind=full", Some(ag), None).await;
    assert_eq!(ag_hard["held_by"], json!(["factory"]), "{ag_hard}");
    assert_eq!(ag_hard["held_for_usage"], true, "{ag_hard}");
    let ag_hard_line =
        usage_line(ag_hard["text"].as_str().unwrap()).expect("antigravity hard line");
    assert!(
        ag_hard_line.contains("hard line 95% (reserve 5%)"),
        "{ag_hard_line}"
    );
    assert!(
        ag_hard_line.contains("The week window resets"),
        "{ag_hard_line}"
    );
    assert!(
        !ag_hard_line.contains("next day's share starts"),
        "must not print past next_day timestamp: {ag_hard_line}"
    );
    let claude_still_free = t.ok("GET", "/v1/snapshot?kind=full", Some(ME), None).await;
    assert_eq!(claude_still_free["held_by"], Value::Null);
}

#[tokio::test]
async fn usage_bucket_samples_retain_7_days_with_downsampling_and_preserve_60m_burn_rate() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default/reserve",
        Some(ME),
        Some(json!({ "reserve": 5.0 })),
    )
    .await;

    let reset_min = 10 * 24 * 60; // 10 days ahead so weekly reset never interferes.
    // Feed readings every 5 minutes across 8 full days (8 * 24 * 12 = 2,304 readings!).
    // Days 0..7 are older than the 7d retention horizon once we reach day 8; days 1..8
    // should be retained with 15m downsampling beyond 2h and full 5m resolution within 2h.
    let mut now_min: i64 = 0;
    let total_hours = 8 * 24;
    for h in 0..total_hours {
        for sub in (0..60).step_by(5) {
            let m = h * 60 + sub;
            let delta = m - now_min;
            if delta > 0 {
                t.advance(TimeDelta::minutes(delta));
                now_min = m;
            }
            // Gently climbing weekly percent, with a known +0.2%/min ramp starting at
            // `final_min - 30` so we can assert the exact burn-rate projection stays pinned
            // to the 10-30m raw window rather than older 7d history.
            let ramp_start = total_hours * 60 - 35;
            let pct = if m >= ramp_start {
                50.0 + ((m - ramp_start) as f64) * 0.2
            } else {
                10.0 + (m as f64) * 0.002
            };
            t.ok(
                "PUT",
                "/v1/usage/antigravity/default",
                None,
                Some(week_reading(m, pct, reset_min)),
            )
            .await;
        }
    }

    let latest_ms = (start() + TimeDelta::minutes(now_min)).timestamp_millis();
    let seven_days_ago_ms =
        (start() + TimeDelta::minutes(now_min) - TimeDelta::days(7)).timestamp_millis();
    let two_hours_ago_ms =
        (start() + TimeDelta::minutes(now_min) - TimeDelta::minutes(120)).timestamp_millis();

    let total_rows = t.count(
        "SELECT COUNT(*) FROM usage_bucket_samples \
         WHERE provider = 'antigravity' AND account = 'default'",
    );
    let raw_rows = t.count(&format!(
        "SELECT COUNT(*) FROM usage_bucket_samples \
         WHERE provider = 'antigravity' AND account = 'default' AND at >= {two_hours_ago_ms}"
    ));
    let older_rows = t.count(&format!(
        "SELECT COUNT(*) FROM usage_bucket_samples \
         WHERE provider = 'antigravity' AND account = 'default' AND at < {two_hours_ago_ms}"
    ));
    let expired_rows = t.count(&format!(
        "SELECT COUNT(*) FROM usage_bucket_samples \
         WHERE provider = 'antigravity' AND account = 'default' AND at < {seven_days_ago_ms}"
    ));
    let oldest_retained_days_ago = {
        let min_at = t.count(
            "SELECT MIN(at) FROM usage_bucket_samples \
             WHERE provider = 'antigravity' AND account = 'default'",
        );
        (latest_ms - min_at) as f64 / (24.0 * 3_600_000.0)
    };

    assert_eq!(expired_rows, 0, "samples older than 7 days must be pruned");
    assert!(
        (6.95..=7.01).contains(&oldest_retained_days_ago),
        "must retain ~7 full days of burn curve history, got {oldest_retained_days_ago:.3}d"
    );
    // Last 2 hours had 25 readings (every 5 minutes inclusive); all raw readings preserved.
    assert!(
        (24..=25).contains(&raw_rows),
        "raw 2h window must keep full-resolution samples, got {raw_rows}"
    );
    // Older 166 hours downsampled to 15-minute buckets: at most 166 * 4 + 1 = 665 rows
    // (instead of 166 * 12 = 1,992 raw rows).
    assert!(
        (650..=670).contains(&older_rows),
        "older 2h..7d samples must be downsampled to 15m buckets (~664 rows), got {older_rows}"
    );
    assert!(
        total_rows <= 700,
        "total sample count per bucket must stay strictly bounded, got {total_rows}"
    );

    // Verify 10-30m burn-rate projection uses ONLY the recent raw window (never the 7d history).
    // Final readings: at now_min - 30m (ramp_start) -> 50.0%, at now_min -> 56.0%.
    // Slope = 0.2%/min -> projected +5m = 56.0 + 1.0 = 57.0%.
    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    let ag = buckets
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["provider"] == "antigravity" && b["account"] == "default")
        .unwrap();
    let projected = ag["pace"]["projected"].as_f64().unwrap();
    assert!(
        (projected - 57.0).abs() < 0.05,
        "burn rate must project strictly from the 10-30m raw window (~57.0%), got {projected}: {ag}"
    );
}

async fn approved_bucket_reserve(
    t: &T,
    provider: &str,
    account: &str,
    agent: Option<&str>,
    body: Value,
) -> (u16, Value) {
    let bearer = format!("Bearer {}", t.user_token);
    let mut headers = vec![("authorization", bearer.as_str())];
    if let Some(agent) = agent {
        headers.push(("x-board-agent", agent));
    }
    let path = format!("/v1/usage/{provider}/{account}/approved");
    let (s, v) = t.send("POST", &path, &headers, Some(body)).await;
    (s.as_u16(), v)
}

#[tokio::test]
async fn approved_usage_bucket_reserve_targets_non_legacy_bucket_without_touching_legacy() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    let reset = 3 * 24 * 60;

    // Seed both legacy anthropic/default (5.5% reserve) and antigravity/default (5.0% reserve,
    // 96.0% weekly usage -> hard_since set).
    t.ok("PUT", "/v1/usage", None, Some(week_reading(0, 40.0, reset)))
        .await;
    t.ok(
        "PUT",
        "/v1/usage/reserve",
        Some(ME),
        Some(json!({ "reserve": 5.5 })),
    )
    .await;
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(week_reading(0, 96.0, reset)),
    )
    .await;
    let (s, _) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": 5.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    let ag = buckets
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["provider"] == "antigravity" && b["account"] == "default")
        .unwrap();
    assert!(
        ag["pace"]["hard_since"].is_string(),
        "96% >= 95% must set hard_since on antigravity/default: {ag}"
    );

    // Non-user token is refused with 403.
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/usage/antigravity/default/approved",
            Some(ME),
            Some(json!({ "said": "turn it off", "reserve": null })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");
    assert!(
        v["next"].as_str().unwrap().contains("board approved usage"),
        "{v}"
    );

    // Requires a registered agent header.
    let (s, v) = approved_bucket_reserve(
        &t,
        "antigravity",
        "default",
        None,
        json!({ "said": "off", "reserve": null }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    let (s, v) = approved_bucket_reserve(
        &t,
        "antigravity",
        "default",
        Some("t3:unknown"),
        json!({ "said": "off", "reserve": null }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (404, Some("not_found")), "{v}");

    // Rejects invalid bucket keys.
    for (p, a) in [("Antigravity", "default"), ("antigravity", "bad$acct")] {
        let (s, v) = approved_bucket_reserve(
            &t,
            p,
            a,
            Some(ME),
            json!({ "said": "off", "reserve": null }),
        )
        .await;
        assert_eq!(
            (s, v["code"].as_str()),
            (400, Some("invalid")),
            "{p}/{a} {v}"
        );
    }

    // Rejects bad payloads (empty/too-long said, missing/bad reserve, non-future until, unknown field).
    for bad in [
        json!({ "said": " ", "reserve": null }),
        json!({ "said": "x".repeat(501), "reserve": null }),
        json!({ "said": "off" }),
        json!({ "said": "off", "reserve": 100.0 }),
        json!({ "said": "off", "reserve": null, "until": at(0) }),
        json!({ "said": "off", "reserve": null, "extra": true }),
    ] {
        let (s, v) =
            approved_bucket_reserve(&t, "antigravity", "default", Some(ME), bad.clone()).await;
        assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{bad} {v}");
    }

    // Apply timed approved reserve disable to antigravity/default until +60m.
    let (s, res) = approved_bucket_reserve(
        &t,
        "antigravity",
        "default",
        Some(ME),
        json!({
            "said": "turn off antigravity reserve until reset",
            "reserve": null,
            "until": at(60),
        }),
    )
    .await;
    assert_eq!(s, 200, "{res}");
    assert_eq!(res["provider"], "antigravity");
    assert_eq!(res["account"], "default");
    assert!(res.get("reserve").is_none(), "{res}");
    assert!(res.get("pace").is_none(), "{res}");
    assert_eq!(res["reserve_until"], at(60));
    assert_eq!(res["reserve_prev"], 5.0);

    // Legacy anthropic/default reserve is completely untouched!
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", None, None).await,
        json!({ "reserve": 5.5 })
    );

    // Audit event names the agent, device, quoted words, and antigravity/default bucket.
    let evs = reserve_events(&t).await;
    let ev = evs.last().unwrap();
    assert_eq!(ev["actor"], ME);
    assert!(ev["board"].is_null());
    assert_eq!(
        ev["payload"],
        json!({
            "provider": "antigravity",
            "account": "default",
            "from": 5.0,
            "to": null,
            "by_user": true,
            "until": at(60),
            "previous": 5.0,
            "approved": "said",
            "said": "turn off antigravity reserve until reset",
            "device": "phone",
        })
    );

    // Repeating the same approved call still records its audit event.
    let count_before = evs.len();
    let (s, _) = approved_bucket_reserve(
        &t,
        "antigravity",
        "default",
        Some(ME),
        json!({
            "said": "still off",
            "reserve": null,
            "until": at(60),
        }),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(reserve_events(&t).await.len(), count_before + 1);

    // Advancing past +60m and sweeping restores antigravity/default to 5.0% and recomputes hard_since.
    t.advance(TimeDelta::minutes(61));
    let swept = t
        .state
        .write(crate::ops::usage::sweep_expired_reserves)
        .await
        .unwrap();
    assert_eq!(swept, 1);
    let buckets = t.ok("GET", "/v1/usage/buckets", None, None).await;
    let ag = buckets
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["provider"] == "antigravity" && b["account"] == "default")
        .unwrap();
    assert_eq!(ag["reserve"], 5.0, "{ag}");
    assert!(ag.get("reserve_until").is_none(), "{ag}");
    assert!(ag.get("reserve_prev").is_none(), "{ag}");
    assert!(
        ag["pace"]["hard_since"].is_string(),
        "restored 5.0% reserve at 96% must recompute hard_since: {ag}"
    );
    // Legacy anthropic/default still untouched at 5.5%.
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", None, None).await,
        json!({ "reserve": 5.5 })
    );

    // Direct bucket endpoint also works on anthropic/default.
    let (s, res) = approved_bucket_reserve(
        &t,
        "anthropic",
        "default",
        Some(ME),
        json!({
            "said": "lower legacy to 3%",
            "reserve": 3.0,
        }),
    )
    .await;
    assert_eq!(s, 200, "{res}");
    assert_eq!(res["provider"], "anthropic");
    assert_eq!(res["account"], "default");
    assert_eq!(res["reserve"], 3.0);
    assert_eq!(
        t.ok("GET", "/v1/usage/reserve", None, None).await,
        json!({ "reserve": 3.0 })
    );
}

#[tokio::test]
async fn reserve_exempt_guard_audit_and_hard_line_snapshot_isolation() {
    let t = T::new();
    t.board("exempt", &[REPO]).await;
    t.board("normal", &[]).await;
    t.board("paused-b", &[]).await;
    t.register(ME, Some(REPO), None).await;
    t.register("t3:normal", None, None).await;
    t.register("t3:mixed", None, None).await;

    // Default is false.
    assert_eq!(
        t.ok("GET", "/v1/boards/exempt", None, None).await["reserve_exempt"],
        false
    );

    // 1. Unapproved agent PATCH attempting to enable reserve_exempt gets 403 naming both routes.
    let (s, err) = t
        .call(
            "PATCH",
            "/v1/boards/exempt",
            Some(ME),
            Some(json!({ "reserve_exempt": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 403, "{err}");
    assert_eq!(err["code"], "forbidden");
    let next = err["next"].as_str().unwrap();
    assert!(
        next.contains("board ask --set-reserve-exempt true")
            && next.contains("board approved board update exempt --reserve-exempt true"),
        "{next}"
    );

    // 2. Direct user PATCH enables reserve_exempt and writes a board_updated audit event.
    let (s, updated) = t
        .as_user(
            "PATCH",
            "/v1/boards/exempt",
            Some(json!({ "reserve_exempt": true, "usage_stop_at": 100 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{updated}");
    assert_eq!(updated["reserve_exempt"], true);
    let evs = t.ok("GET", "/v1/events?board=exempt", None, None).await["events"]
        .as_array()
        .unwrap()
        .clone();
    let last = evs.last().unwrap();
    assert_eq!(last["type"], "board_updated");
    assert_eq!(last["payload"]["reserve_exempt"], true);
    assert!(
        last["payload"]["fields"]
            .as_array()
            .unwrap()
            .contains(&json!("reserve_exempt")),
        "{last}"
    );

    // 3. Agent may restate true (no-op) and turn it off (false).
    let (s, same) = t
        .call(
            "PATCH",
            "/v1/boards/exempt",
            Some(ME),
            Some(json!({ "reserve_exempt": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{same}");
    let (s, off) = t
        .call(
            "PATCH",
            "/v1/boards/exempt",
            Some(ME),
            Some(json!({ "reserve_exempt": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{off}");
    assert_eq!(off["reserve_exempt"], false);

    // 4. Ask approval route enables reserve_exempt and records approved: "ask".
    let (s, ask) = t
        .call(
            "POST",
            "/v1/asks",
            Some(ME),
            Some(json!({
                "board": "exempt",
                "agent": ME,
                "kind": "decision",
                "question": "Exempt exempt from weekly reserve?",
                "options": ["Keep protected"],
                "change": { "reserve_exempt": true },
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ask}");
    assert_eq!(
        ask["options"],
        json!(["Apply: reserve_exempt=true", "Keep protected"])
    );
    let ask_id = ask["id"].as_i64().unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "Apply: reserve_exempt=true" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(
        t.ok("GET", "/v1/boards/exempt", None, None).await["reserve_exempt"],
        true
    );
    let evs = t.ok("GET", "/v1/events?board=exempt", None, None).await["events"]
        .as_array()
        .unwrap()
        .clone();
    let ask_ev = evs
        .iter()
        .rev()
        .find(|e| e["type"] == "board_updated")
        .unwrap();
    assert_eq!(ask_ev["payload"]["approved"], "ask", "{ask_ev}");
    assert_eq!(ask_ev["payload"]["reserve_exempt"], true, "{ask_ev}");

    // Turn back off, then test approved-in-chat route (device token refused 403; user token succeeds).
    let (s, _) = t
        .call(
            "PATCH",
            "/v1/boards/exempt",
            Some(ME),
            Some(json!({ "reserve_exempt": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, denied) = t
        .call(
            "POST",
            "/v1/boards/exempt/approved",
            Some(ME),
            Some(json!({
                "said": "exempt this board",
                "change": { "reserve_exempt": true },
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 403, "{denied}");

    let bearer = format!("Bearer {}", t.user_token);
    let (s, approved) = t
        .send(
            "POST",
            "/v1/boards/exempt/approved",
            &[("authorization", bearer.as_str()), ("x-board-agent", ME)],
            Some(json!({
                "said": "exempt this board from weekly reserve",
                "change": { "reserve_exempt": true },
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{approved}");
    assert_eq!(approved["reserve_exempt"], true);
    let evs = t.ok("GET", "/v1/events?board=exempt", None, None).await["events"]
        .as_array()
        .unwrap()
        .clone();
    let said_ev = evs.last().unwrap();
    assert_eq!(said_ev["type"], "board_updated");
    assert_eq!(said_ev["actor"], ME);
    assert_eq!(said_ev["payload"]["approved"], "said");
    assert_eq!(said_ev["payload"]["reserve_exempt"], true);
    assert_eq!(
        said_ev["payload"]["said"],
        "exempt this board from weekly reserve"
    );

    // 5. Breach weekly hard reserve (95% >= 100 - 5.5 = 94.5%, with usage_stop_at = 100 on both).
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/normal",
            Some(json!({ "usage_stop_at": 100 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, _) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 5.5 })))
        .await;
    assert_eq!(s.as_u16(), 200);

    let t_ex = t.task(ME, "exempt", "Exempt work").await;
    assert!(t.claim(ME, &t_ex).await.0.is_success());
    let t_norm = t.task("t3:normal", "normal", "Normal work").await;
    assert!(t.claim("t3:normal", &t_norm).await.0.is_success());

    // Pause `paused-b` at +1m, then breach hard reserve at +5m so hard_since > paused_at.
    t.advance(TimeDelta::minutes(1));
    let paused_at = at(1);
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/paused-b",
            Some(json!({ "status": "paused" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let t_ex_mixed = t.task("t3:mixed", "exempt", "Mixed exempt work").await;
    let t_p_mixed = t.task("t3:mixed", "paused-b", "Mixed paused work").await;
    t.exec(&format!(
        "UPDATE tasks SET status = 'doing', owner = 't3:mixed' WHERE id IN ('{t_ex_mixed}', '{t_p_mixed}')"
    ));

    t.advance(TimeDelta::minutes(4)); // +5m
    let reset = 3 * 24 * 60;
    t.ok("PUT", "/v1/usage", None, Some(week_reading(5, 95.0, reset)))
        .await;

    // Exempt active board is NOT held, has no pace stop, and shows `reserve exempt` in full snapshot.
    let ex_alerts = t
        .ok("GET", "/v1/snapshot?kind=alerts", Some(ME), None)
        .await;
    assert_eq!(ex_alerts["held_by"], Value::Null, "{ex_alerts}");
    assert!(ex_alerts.get("held_for_usage").is_none(), "{ex_alerts}");
    let ex_full = t.ok("GET", "/v1/snapshot?kind=full", Some(ME), None).await;
    assert_eq!(ex_full["held_by"], Value::Null, "{ex_full}");
    let uline = usage_line(ex_full["text"].as_str().unwrap()).unwrap();
    assert!(
        uline.contains("reserve exempt") && !uline.contains("pace:"),
        "{uline}"
    );
    let ex_yaml = t
        .ok("GET", "/v1/snapshot?kind=full&format=yaml", Some(ME), None)
        .await;
    assert!(
        ex_yaml["text"]
            .as_str()
            .unwrap()
            .contains("  reserve_exempt: true\n"),
        "yaml snapshot must include reserve_exempt: true: {ex_yaml}"
    );
    let ex_json = t
        .ok("GET", "/v1/snapshot?kind=full&format=json", Some(ME), None)
        .await;
    let ex_json_body: Value = serde_json::from_str(
        ex_json["text"]
            .as_str()
            .unwrap()
            .lines()
            .find(|l| l.starts_with('{'))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(ex_json_body["usage"]["reserve_exempt"], true);
    assert!(ex_json_body["usage"].get("pace").is_none());
    let ex_delta = t.ok("GET", "/v1/snapshot?kind=delta", Some(ME), None).await;
    assert_eq!(
        ex_delta["text"], "",
        "exempt board must not emit pace delta stop: {ex_delta}"
    );

    // Non-exempt active board IS held with held_for_usage = true and held_since = hard_since.
    let norm_alerts = t
        .ok("GET", "/v1/snapshot?kind=alerts", Some("t3:normal"), None)
        .await;
    assert_eq!(norm_alerts["held_by"], json!(["normal"]), "{norm_alerts}");
    assert_eq!(norm_alerts["held_for_usage"], true, "{norm_alerts}");
    assert_eq!(norm_alerts["held_since"], at(5), "{norm_alerts}");

    // Mixed agent (active exempt + genuinely paused non-exempt): held ONLY by paused-b,
    // with held_for_usage = false (absent) and held_since = paused_at (NOT hard_since!).
    let mixed = t
        .ok("GET", "/v1/snapshot?kind=alerts", Some("t3:mixed"), None)
        .await;
    assert_eq!(mixed["held_by"], json!(["paused-b"]), "{mixed}");
    assert!(
        mixed.get("held_for_usage").is_none(),
        "genuinely paused board alone must not set held_for_usage: {mixed}"
    );
    assert_eq!(mixed["held_since"], paused_at, "{mixed}");

    // 6. usage_stop_at STILL applies on the exempt board when breached (lower to 90% with 95% week).
    let (s, _) = t
        .call(
            "PATCH",
            "/v1/boards/exempt",
            Some(ME),
            Some(json!({ "usage_stop_at": 90 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let ex_over = t.ok("GET", "/v1/snapshot?kind=delta", Some(ME), None).await;
    assert!(
        ex_over["text"]
            .as_str()
            .unwrap()
            .contains("week 95% >= this board's stop at 90%"),
        "usage_stop_at must still stop an exempt board: {ex_over}"
    );
}
