use chrono::TimeDelta;
use serde_json::json;

use super::{REPO, T, USER, defaults};

const A: &str = "t3:alpha";

async fn ask(t: &T, question: &str) -> i64 {
    t.register(A, None, None).await;
    if t.call("GET", "/v1/boards/factory", None, None)
        .await
        .0
        .as_u16()
        == 404
    {
        t.board("factory", &[]).await;
    }
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "kind": "decision", "question": question,
                "options": ["yes", "no"],
            })),
        )
        .await;
    assert_eq!(ask["status"], "open");
    ask["id"].as_i64().unwrap()
}

#[tokio::test]
async fn only_the_user_answers_and_the_channel_is_recorded() {
    let t = T::new();
    let id = ask(&t, "Ship it?").await;
    let path = format!("/v1/asks/{id}/answer");
    let (s, v) = t
        .call("POST", &path, Some(A), Some(json!({ "answer": "yes" })))
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    let (s, v) = t
        .as_user("POST", &path, Some(json!({ "answer": "yes" })))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(
        (v["answer"].as_str(), v["answered_via"].as_str()),
        (Some("yes"), Some("cli"))
    );
    let (s, v) = t
        .as_user("POST", &path, Some(json!({ "answer": "no" })))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition"))
    );

    let id = ask(&t, "Which port?").await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/asks/{id}/answer"),
            &[("tailscale-user-login", USER)],
            Some(json!({ "answer": "7377" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["answered_via"].as_str()), (200, Some("web")));
    let events = t.ok("GET", "/v1/events?since=0", None, None).await;
    let answered: Vec<_> = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "ask_answered")
        .collect();
    assert_eq!(answered.len(), 2);
    assert_eq!(answered[1]["actor"], "user");
    assert_eq!(answered[1]["payload"]["via"], "web");
    assert_eq!(answered[1]["payload"]["agent"], A);
}

#[tokio::test]
async fn only_the_asker_withdraws_an_open_ask() {
    let t = T::new();
    let id = ask(&t, "Rename the crate?").await;
    t.register("t3:beta", None, None).await;
    let path = format!("/v1/asks/{id}/withdraw");
    let (s, _) = t
        .call(
            "POST",
            &path,
            Some("t3:beta"),
            Some(json!({ "agent": "t3:beta" })),
        )
        .await;
    assert_eq!(s.as_u16(), 403);
    let withdrawn = t
        .ok("POST", &path, Some(A), Some(json!({ "agent": A })))
        .await;
    assert_eq!(withdrawn["status"], "withdrawn");
    let (_, code, _) = t
        .fail("POST", &path, Some(A), Some(json!({ "agent": A })))
        .await;
    assert_eq!(code, "invalid_transition");
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{id}/answer"),
            Some(json!({ "answer": "x" })),
        )
        .await;
    assert_eq!(s.as_u16(), 400);
    assert_eq!(
        t.ok("GET", "/v1/asks?status=open", None, None).await,
        json!([])
    );
    assert_eq!(
        t.ok("GET", "/v1/asks?status=withdrawn&board=factory", None, None)
            .await[0]["id"],
        id
    );
}

#[tokio::test]
async fn a_limit_lists_the_newest_asks_oldest_first() {
    let t = T::new();
    let ids = [
        ask(&t, "first").await,
        ask(&t, "second").await,
        ask(&t, "third").await,
    ];
    t.board("other", &[]).await;
    let listed = |path: &'static str| async {
        let asks = t.ok("GET", path, None, None).await;
        let asks: Vec<i64> = asks
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["id"].as_i64().unwrap())
            .collect();
        asks
    };
    // Without a limit every ask is listed, as before.
    assert_eq!(listed("/v1/asks").await, ids);
    assert_eq!(listed("/v1/asks?limit=2").await, ids[1..]);
    assert_eq!(listed("/v1/asks?limit=3").await, ids);
    assert_eq!(listed("/v1/asks?limit=9").await, ids);
    // A limit of 0 reads as 1.
    assert_eq!(listed("/v1/asks?limit=0").await, ids[2..]);
    // The limit counts the asks that pass the filters.
    let path = format!("/v1/asks/{}/withdraw", ids[2]);
    t.ok("POST", &path, Some(A), Some(json!({ "agent": A })))
        .await;
    assert_eq!(listed("/v1/asks?status=open&limit=1").await, ids[1..2]);
    assert_eq!(
        listed("/v1/asks?status=open&board=factory&limit=5").await,
        ids[..2]
    );
    assert_eq!(listed("/v1/asks?board=other&limit=5").await, [0i64; 0]);
    let (status, code, _) = t.fail("GET", "/v1/asks?limit=x", None, None).await;
    assert_eq!((status, code.as_str()), (400, "invalid"));
}

#[tokio::test]
async fn ask_fields_are_validated() {
    let t = T::new();
    ask(&t, "first").await;
    let body = |question: &str, options: Vec<String>| json!({ "agent": A, "board": "factory", "kind": "action", "question": question, "options": options });
    for bad in [
        body("  ", vec![]),
        body(&"q".repeat(defaults().question_chars + 1), vec![]),
        body("ok?", (0..9).map(|i| i.to_string()).collect()),
        body("ok?", vec!["x".repeat(61)]),
        body("ok?", vec!["two\nlines".to_owned()]),
    ] {
        let (status, code, _) = t.fail("POST", "/v1/asks", Some(A), Some(bad)).await;
        assert_eq!((status, code.as_str()), (400, "invalid"));
    }
    // A question takes 1,500 characters (ask #98).
    assert_eq!(defaults().question_chars, 1500);
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(body(&"q".repeat(1500), vec![])),
    )
    .await;
    let (status, _, _) = t
        .fail(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "nope", "kind": "action", "question": "x",
            })),
        )
        .await;
    assert_eq!(status, 404);
    let (s, _) = t
        .as_user(
            "POST",
            "/v1/asks/999/answer",
            Some(json!({ "answer": "x" })),
        )
        .await;
    assert_eq!(s.as_u16(), 404);
}

#[tokio::test]
async fn one_ask_is_read_by_id_in_any_status() {
    let t = T::new();
    let id = ask(&t, "Ship it?").await;
    let path = format!("/v1/asks/{id}");
    let v = t.ok("GET", &path, None, None).await;
    assert_eq!(
        (v["id"].as_i64(), v["status"].as_str()),
        (Some(id), Some("open"))
    );
    t.as_user(
        "POST",
        &format!("{path}/answer"),
        Some(json!({ "answer": "yes" })),
    )
    .await;
    let v = t.ok("GET", &path, None, None).await;
    assert_eq!(
        (v["status"].as_str(), v["answer"].as_str()),
        (Some("answered"), Some("yes"))
    );
    let (status, code, _) = t.fail("GET", "/v1/asks/999", None, None).await;
    assert_eq!((status, code.as_str()), (404, "not_found"));
}

#[tokio::test]
async fn an_ask_warns_of_the_boards_other_open_asks_under_30_minutes_old() {
    const B: &str = "t3:beta";
    let t = T::new();
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.board("factory", &[]).await;
    t.board("docs", &[]).await;
    let task = t.task(A, "factory", "Pick a storage engine").await;
    let ask = |agent: &'static str, board: &'static str, task: Option<String>| {
        let t = &t;
        async move {
            t.ok(
                "POST",
                "/v1/asks",
                Some(agent),
                Some(json!({
                    "agent": agent, "board": board, "task": task, "kind": "decision",
                    "question": "Which one?",
                })),
            )
            .await
        }
    };

    // Alone on its board: no warning, and the answer is the plain ask.
    let first = ask(A, "factory", Some(task.clone())).await;
    assert!(first.get("warning").is_none(), "{first}");
    let first_id = first["id"].as_i64().unwrap();

    // Another board's ask is not a duplicate.
    t.advance(TimeDelta::minutes(10));
    let docs = ask(B, "docs", None).await;
    assert!(docs.get("warning").is_none(), "{docs}");

    // Ten minutes later on the same board: made, with a warning naming the first ask.
    let second = ask(B, "factory", None).await;
    assert_eq!(second["status"], "open");
    let second_id = second["id"].as_i64().unwrap();
    let warning = second["warning"].as_str().unwrap();
    assert!(
        warning.starts_with(&format!(
            "board factory has 1 other open ask under 30 minutes old: #{first_id} on {task} by {A}, 10m ago."
        )),
        "{warning}"
    );
    assert!(
        warning.ends_with(&format!(
            "If ask #{second_id} repeats one of them, keep one and withdraw the other \
             (ask_withdraw; CLI: board withdraw <id>)."
        )),
        "{warning}"
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM asks WHERE status = 'open'"),
        3
    );

    // The first ask is now 35 minutes old: only the second is named, by its asker.
    t.advance(TimeDelta::minutes(25));
    let third = ask(A, "factory", None).await;
    let warning = third["warning"].as_str().unwrap();
    assert!(
        warning.contains(&format!("#{second_id} on no task by {B}, 25m ago")),
        "{warning}"
    );
    assert!(!warning.contains(&format!("#{first_id} ")), "{warning}");

    // Answered and withdrawn asks are not named; the asker's own ask is "you".
    t.as_user(
        "POST",
        &format!("/v1/asks/{second_id}/answer"),
        Some(json!({ "answer": "SQLite" })),
    )
    .await;
    t.advance(TimeDelta::minutes(1));
    let fourth = ask(A, "factory", None).await;
    let warning = fourth["warning"].as_str().unwrap();
    let third_id = third["id"].as_i64().unwrap();
    assert!(
        warning.contains(&format!("#{third_id} on no task by you, 1m ago")),
        "{warning}"
    );
    assert!(!warning.contains(&format!("#{second_id} ")), "{warning}");

    // An ask exactly 30 minutes old is no longer named.
    t.advance(TimeDelta::minutes(29));
    let sixth = ask(A, "factory", None).await;
    let warning = sixth["warning"].as_str().unwrap();
    assert!(
        warning.starts_with("board factory has 1 other open ask under 30 minutes old: #"),
        "{warning}"
    );
    assert!(!warning.contains(&format!("#{third_id} ")), "{warning}");

    // Once the others are 30 minutes old, nothing is named.
    t.advance(TimeDelta::minutes(31));
    let fifth = ask(A, "factory", None).await;
    assert!(fifth.get("warning").is_none(), "{fifth}");
}

/// The newest `board_updated` event.
async fn last_board_update(t: &T) -> serde_json::Value {
    let page = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    page["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "board_updated")
        .cloned()
        .unwrap_or_default()
}

async fn ask_with_change(
    t: &T,
    change: serde_json::Value,
) -> (axum::http::StatusCode, serde_json::Value) {
    t.register(A, None, None).await;
    t.call(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "agent": A, "board": "factory", "kind": "decision",
            "question": "Run two tasks at once?", "options": ["Keep 1"], "change": change,
        })),
    )
    .await
}

#[tokio::test]
async fn the_approving_option_of_an_ask_applies_its_board_change() {
    let t = T::new();
    t.board("factory", &[]).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "usage_stop_at": 90 })),
    )
    .await;
    let (s, ask) = ask_with_change(&t, json!({ "parallel_tasks": 2, "usage_stop_at": 95 })).await;
    assert_eq!(s.as_u16(), 200, "{ask}");
    // The server writes the approving option, first, so the user reads what it applies.
    assert_eq!(
        ask["options"],
        json!(["Apply: parallel_tasks=2, usage_stop_at=95", "Keep 1"])
    );
    assert_eq!(
        ask["change"],
        json!({ "parallel_tasks": 2, "usage_stop_at": 95 })
    );
    let id = ask["id"].as_i64().unwrap();
    // Asking changes nothing.
    assert_eq!(
        t.ok("GET", "/v1/boards/factory", None, None).await["parallel_tasks"],
        1
    );

    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{id}/answer"),
            Some(json!({ "answer": "Apply: parallel_tasks=2, usage_stop_at=95" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(
        (
            board["parallel_tasks"].as_u64(),
            board["usage_stop_at"].as_u64()
        ),
        (Some(2), Some(95))
    );
    // The event names the user, the ask, its asker and the values.
    let event = last_board_update(&t).await;
    assert_eq!(event["actor"], "user", "{event}");
    assert_eq!(
        event["payload"],
        json!({
            "fields": ["parallel_tasks", "usage_stop_at"], "parallel_tasks": 2,
            "usage_stop_at": 95, "approved": "ask", "ask": id, "agent": A,
        })
    );
}

#[tokio::test]
async fn another_answer_to_an_ask_with_a_change_applies_nothing() {
    let t = T::new();
    t.board("factory", &[]).await;
    for answer in ["Keep 1", "yes", "Apply: parallel_tasks=3"] {
        let (_, ask) = ask_with_change(&t, json!({ "parallel_tasks": 2 })).await;
        let id = ask["id"].as_i64().unwrap();
        let (s, v) = t
            .as_user(
                "POST",
                &format!("/v1/asks/{id}/answer"),
                Some(json!({ "answer": answer })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{v}");
        assert_eq!(
            t.ok("GET", "/v1/boards/factory", None, None).await["parallel_tasks"],
            1,
            "{answer}"
        );
    }
    // An ask without a change whose option copies the approving text applies nothing.
    let id = ask(&t, "Ship it?").await;
    t.ok(
        "POST",
        &format!("/v1/asks/{id}/withdraw"),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let plain = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "kind": "decision", "question": "Two?",
                "options": ["Apply: parallel_tasks=2"],
            })),
        )
        .await;
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{}/answer", plain["id"]),
            Some(json!({ "answer": "Apply: parallel_tasks=2" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(
        t.ok("GET", "/v1/boards/factory", None, None).await["parallel_tasks"],
        1
    );
}

#[tokio::test]
async fn an_ask_carries_only_the_user_only_board_settings() {
    let t = T::new();
    t.board("factory", &[]).await;
    for (change, code) in [
        (json!({}), "invalid"),
        (json!({ "parallel_tasks": 9 }), "invalid"),
        (json!({ "usage_stop_at": 0 }), "invalid"),
        // No other board setting, and nothing else, passes through an approval.
        (
            json!({ "parallel_tasks": 2, "status": "closed" }),
            "invalid",
        ),
        (json!({ "autopilot": true }), "invalid"),
    ] {
        let (s, v) = ask_with_change(&t, change.clone()).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some(code)),
            "{change} {v}"
        );
    }
    // The longest approving option fits an option.
    let (s, v) = ask_with_change(
        &t,
        json!({ "parallel_tasks": 4, "usage_stop_at": 100, "temporary": false }),
    )
    .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert!(
        v["options"][0].as_str().unwrap().chars().count() <= board_proto::ASK_OPTION_CHARS_MAX,
        "{v}"
    );
}

#[tokio::test]
async fn a_late_approving_answer_never_lowers_a_setting_and_typed_text_counts() {
    let t = T::new();
    t.board("factory", &[]).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "usage_stop_at": 90 })),
    )
    .await;
    let (s, ask) = ask_with_change(&t, json!({ "parallel_tasks": 2, "usage_stop_at": 95 })).await;
    assert_eq!(s.as_u16(), 200, "{ask}");
    let id = ask["id"].as_i64().unwrap();
    // The user raises the board past the ask before answering it.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "parallel_tasks": 4 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    // The option typed as text, with spaces around it, is the option.
    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{id}/answer"),
            Some(json!({ "answer": " Apply: parallel_tasks=2, usage_stop_at=95 " })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(
        (
            board["parallel_tasks"].as_u64(),
            board["usage_stop_at"].as_u64()
        ),
        (Some(4), Some(95))
    );
    let payload = last_board_update(&t).await["payload"].clone();
    assert_eq!(payload["fields"], json!(["usage_stop_at"]), "{payload}");
    assert_eq!(payload["not_lowered"], json!(["parallel_tasks"]));
    assert!(payload.get("parallel_tasks").is_none(), "{payload}");
}

#[tokio::test]
async fn an_agents_own_option_may_not_read_as_the_approving_one() {
    let t = T::new();
    t.board("factory", &[]).await;
    t.register(A, None, None).await;
    for option in ["Apply: parallel_tasks=2", " apply: parallel_tasks=4"] {
        let (code, err, v) = t
            .fail(
                "POST",
                "/v1/asks",
                Some(A),
                Some(json!({
                    "agent": A, "board": "factory", "kind": "decision",
                    "question": "Run two tasks at once?", "options": [option],
                    "change": { "parallel_tasks": 2 },
                })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");
    }
}

#[tokio::test]
async fn timed_board_change_on_ask_validates_until_and_skips_if_answered_late() {
    let t = T::new();
    let at = |minutes: i64| super::iso(super::start() + TimeDelta::minutes(minutes));
    t.board("factory", &[]).await;

    // Non-future until is refused at ask creation.
    let (s, v) = ask_with_change(&t, json!({ "parallel_tasks": 3, "until": at(0) })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    // Answering before `until` applies the timed raise with its approving option.
    let (s, ask) = ask_with_change(&t, json!({ "parallel_tasks": 3, "until": at(60) })).await;
    assert_eq!(s.as_u16(), 200, "{ask}");
    let opt = ask["options"][0].as_str().unwrap().to_owned();
    assert!(opt.starts_with("Apply: parallel_tasks=3 until "), "{opt}");
    let id = ask["id"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{id}/answer"),
            Some(json!({ "answer": opt })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["parallel_tasks"], 3);
    assert_eq!(board["parallel_tasks_prev"], 1);
    assert_eq!(board["parallel_tasks_until"], at(60));

    // Expire it back to 1.
    t.advance(TimeDelta::minutes(60));
    t.state
        .write(crate::ops::boards::sweep_expired_limits)
        .await
        .unwrap();
    assert_eq!(
        t.ok("GET", "/v1/boards/factory", None, None).await["parallel_tasks"],
        1
    );

    // An ask answered after `until` has passed does not apply the expired limit, sets
    // `expired_before_answer: true`, omits `until` from the event, and still applies `temporary`.
    let (s, late_ask) = ask_with_change(
        &t,
        json!({ "parallel_tasks": 3, "temporary": true, "until": at(90) }),
    )
    .await;
    assert_eq!(s.as_u16(), 200, "{late_ask}");
    let late_opt = late_ask["options"][0].as_str().unwrap().to_owned();
    let late_id = late_ask["id"].as_i64().unwrap();
    t.advance(TimeDelta::minutes(40)); // now at +100m > +90m
    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{late_id}/answer"),
            Some(json!({ "answer": late_opt })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["parallel_tasks"], 1);
    assert!(board.get("parallel_tasks_until").is_none());
    assert_eq!(board["temporary"], true);
    let payload = last_board_update(&t).await["payload"].clone();
    assert_eq!(payload["expired_before_answer"], true, "{payload}");
    assert!(payload.get("until").is_none(), "{payload}");
    assert_eq!(payload["fields"], json!(["temporary"]), "{payload}");
}

#[tokio::test]
async fn approved_ask_answer_records_agent_and_words_and_applies_change() {
    const B: &str = "t3:beta";
    let t = T::new();
    let id = ask(&t, "Unblock deploy?").await;
    t.register(B, None, None).await;
    let path = format!("/v1/asks/{id}/approved");
    let user_bearer = format!("Bearer {}", t.user_token);

    // Regular device token is refused with 403 and a hint naming `board approved answer`.
    let (s, v) = t
        .call(
            "POST",
            &path,
            Some(B),
            Some(json!({ "said": "go ahead", "answer": "yes" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("board approved answer"),
        "{v}"
    );

    // Missing or unregistered X-Board-Agent is refused.
    let (s, v) = t
        .as_user(
            "POST",
            &path,
            Some(json!({ "said": "go ahead", "answer": "yes" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", "t3:ghost"),
            ],
            Some(json!({ "said": "go ahead", "answer": "yes" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (404, Some("not_found")));

    // Invalid payloads (empty said, overlong said, empty answer, unknown field) are refused.
    for bad in [
        json!({ "said": "   ", "answer": "yes" }),
        json!({ "said": "x".repeat(board_proto::APPROVAL_SAID_CHARS_MAX + 1), "answer": "yes" }),
        json!({ "said": "go ahead", "answer": "   " }),
        json!({ "said": "go ahead", "answer": "yes", "extra": true }),
    ] {
        let (s, v) = t
            .send(
                "POST",
                &path,
                &[
                    ("authorization", user_bearer.as_str()),
                    ("x-board-agent", B),
                ],
                Some(bad),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid")),
            "{v}"
        );
    }

    // Valid approved answer records agent, said, and device, and refuses a repeat answer.
    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "go ahead and unblock them", "answer": "yes" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["status"], "answered");
    assert_eq!(v["answer"], "yes");
    assert_eq!(v["answered_via"], "cli");

    let events = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let answered = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "ask_answered")
        .unwrap();
    assert_eq!(answered["actor"], B);
    assert_eq!(answered["payload"]["id"], id);
    assert_eq!(answered["payload"]["agent"], A);
    assert_eq!(answered["payload"]["approved"], "said");
    assert_eq!(answered["payload"]["said"], "go ahead and unblock them");
    assert_eq!(answered["payload"]["device"], "phone");

    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "again", "answer": "no" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition"))
    );

    // Answering an ask that carries a BoardChange applies the change with approved="said".
    let (s, ask_change) = ask_with_change(&t, json!({ "parallel_tasks": 2 })).await;
    assert_eq!(s.as_u16(), 200, "{ask_change}");
    let cid = ask_change["id"].as_i64().unwrap();
    let opt = ask_change["options"][0].as_str().unwrap().to_owned();
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/asks/{cid}/approved"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "yes raise it to 2", "answer": opt })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["parallel_tasks"], 2);
    let bu = last_board_update(&t).await;
    assert_eq!(bu["actor"], B);
    assert_eq!(bu["payload"]["approved"], "said");
    assert_eq!(bu["payload"]["ask"], cid);
    assert_eq!(bu["payload"]["agent"], A);
    assert_eq!(bu["payload"]["said"], "yes raise it to 2");

    // Approved ask answer preserves ask-change staleness semantics: never lowers a higher
    // board value and skips an expired `until` without failing the answer.
    let until = super::iso(super::start() + TimeDelta::minutes(30));
    let (s, stale_ask) = ask_with_change(
        &t,
        json!({ "parallel_tasks": 1, "temporary": true, "until": until }),
    )
    .await;
    assert_eq!(s.as_u16(), 200, "{stale_ask}");
    let sid = stale_ask["id"].as_i64().unwrap();
    let sopt = stale_ask["options"][0].as_str().unwrap().to_owned();
    t.advance(TimeDelta::minutes(40));
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/asks/{sid}/approved"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "go ahead anyway", "answer": sopt })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["parallel_tasks"], 2);
    assert_eq!(board["temporary"], true);
    let bu = last_board_update(&t).await;
    assert_eq!(bu["payload"]["expired_before_answer"], true, "{bu}");
    assert_eq!(bu["payload"]["approved"], "said", "{bu}");
    assert_eq!(bu["payload"]["ask"], sid, "{bu}");
}

async fn ask_on_task(t: &T, agent: &str, task: &str, question: &str) -> i64 {
    t.ok(
        "POST",
        "/v1/asks",
        Some(agent),
        Some(json!({
            "agent": agent,
            "board": "factory",
            "task": task,
            "kind": "decision",
            "question": question,
            "options": ["yes", "no"],
        })),
    )
    .await["id"]
        .as_i64()
        .unwrap()
}

async fn ask_withdrawn_events(t: &T) -> Vec<serde_json::Value> {
    t.ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "ask_withdrawn")
        .cloned()
        .collect()
}

#[tokio::test]
async fn completing_doing_or_review_task_auto_withdraws_open_asks_while_blocked_guard_holds() {
    const B: &str = "t3:beta";
    let t = T::new();
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.board("factory", &[]).await;
    t.set_parallel_tasks("factory", 4).await;

    // 1. doing -> done auto-withdraws open asks (even asked by another agent) and leaves
    //    already-answered asks untouched.
    let doing_task = t.task(A, "factory", "Doing task with asks").await;
    let (s, v) = t.claim(A, &doing_task).await;
    assert!(s.is_success(), "{v}");
    let open_by_a = ask_on_task(&t, A, &doing_task, "Open by owner?").await;
    let open_by_b = ask_on_task(&t, B, &doing_task, "Open by peer?").await;
    let answered_id = ask_on_task(&t, A, &doing_task, "Already answered?").await;
    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{answered_id}/answer"),
            Some(json!({ "answer": "yes" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let board_ask = ask(&t, "Unrelated board ask?").await;

    let version = t.get_task(&doing_task).await["version"].as_i64().unwrap();
    t.ok(
        "POST",
        &format!("/v1/tasks/{doing_task}/done"),
        Some(A),
        Some(json!({
            "agent": A,
            "version": version,
            "evidence": [{ "kind": "check", "value": "cargo test", "exit_code": 0 }],
        })),
    )
    .await;

    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{open_by_a}"), None, None)
            .await["status"],
        "withdrawn"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{open_by_b}"), None, None)
            .await["status"],
        "withdrawn"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{answered_id}"), None, None)
            .await["status"],
        "answered"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{board_ask}"), None, None)
            .await["status"],
        "open"
    );
    let withdrawn = ask_withdrawn_events(&t).await;
    assert_eq!(withdrawn.len(), 2, "{withdrawn:?}");
    for (ev, expected_id) in withdrawn.iter().zip([open_by_a, open_by_b]) {
        assert_eq!(ev["actor"], A, "{ev}");
        assert_eq!(ev["board"], "factory", "{ev}");
        assert_eq!(ev["task"], doing_task, "{ev}");
        assert_eq!(ev["payload"]["id"], expected_id, "{ev}");
        assert_eq!(ev["payload"]["auto"], true, "{ev}");
        assert_eq!(ev["payload"]["cause"], "task_done", "{ev}");
        assert_eq!(ev["payload"]["task_status"], "done", "{ev}");
        assert!(
            ev["payload"]["reason"]
                .as_str()
                .unwrap_or("")
                .contains(&doing_task),
            "{ev}"
        );
    }

    // 2. review -> done auto-withdraws open asks too.
    let review_task = t.task(A, "factory", "Review task with ask").await;
    let (s, v) = t.claim(A, &review_task).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t
        .patch(A, &review_task, json!({ "status": "review" }))
        .await;
    assert!(s.is_success(), "{v}");
    let review_ask = ask_on_task(&t, B, &review_task, "Still needed in review?").await;

    let version = t.get_task(&review_task).await["version"].as_i64().unwrap();
    t.ok(
        "POST",
        &format!("/v1/tasks/{review_task}/done"),
        Some(A),
        Some(json!({
            "agent": A,
            "version": version,
            "evidence": [{ "kind": "pr", "value": "https://example.test/pr/1" }],
        })),
    )
    .await;

    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{review_ask}"), None, None)
            .await["status"],
        "withdrawn"
    );
    let withdrawn = ask_withdrawn_events(&t).await;
    assert_eq!(withdrawn.len(), 3, "{withdrawn:?}");
    assert_eq!(withdrawn[2]["task"], review_task);
    assert_eq!(withdrawn[2]["payload"]["id"], review_ask);
    assert_eq!(withdrawn[2]["payload"]["cause"], "task_done");

    // 3. blocked -> done guard is preserved when an open ask holds the blocked task.
    let blocked_task = t.task(A, "factory", "Blocked task waiting on ask").await;
    let (s, v) = t.claim(A, &blocked_task).await;
    assert!(s.is_success(), "{v}");
    let blocked_ask = ask_on_task(&t, A, &blocked_task, "Need approval?").await;
    let (s, v) = t
        .patch(
            A,
            &blocked_task,
            json!({ "status": "blocked", "blocked_reason": "waiting on user" }),
        )
        .await;
    assert!(s.is_success(), "{v}");

    let version = t.get_task(&blocked_task).await["version"].as_i64().unwrap();
    let (status, code, body) = t
        .fail(
            "POST",
            &format!("/v1/tasks/{blocked_task}/done"),
            Some(A),
            Some(json!({
                "agent": A,
                "version": version,
                "evidence": [{ "kind": "check", "value": "cargo test", "exit_code": 0 }],
            })),
        )
        .await;
    assert_eq!(
        (status, code.as_str()),
        (400, "invalid_transition"),
        "{body}"
    );
    assert!(
        body["message"]
            .as_str()
            .unwrap_or("")
            .contains(&format!("waits on ask #{blocked_ask}")),
        "{body}"
    );
    assert_eq!(t.get_task(&blocked_task).await["status"], "blocked");
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{blocked_ask}"), None, None)
            .await["status"],
        "open"
    );
    assert_eq!(ask_withdrawn_events(&t).await.len(), 3);
}

#[tokio::test]
async fn dropping_a_task_auto_withdraws_its_open_asks() {
    const B: &str = "t3:beta";
    let t = T::new();
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.board("factory", &[]).await;
    t.set_parallel_tasks("factory", 4).await;

    // 1. Blocked task dropped by its owner withdraws open asks (including peer asks),
    //    keeps already-answered asks answered, and leaves other tasks' asks open.
    let blocked = t.task(A, "factory", "Blocked task to drop").await;
    let (s, v) = t.claim(A, &blocked).await;
    assert!(s.is_success(), "{v}");
    let blocked_ask_1 = ask_on_task(&t, A, &blocked, "Proceed with A?").await;
    let blocked_ask_2 = ask_on_task(&t, B, &blocked, "Proceed with B?").await;
    let answered_on_blocked = ask_on_task(&t, A, &blocked, "Already settled?").await;
    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{answered_on_blocked}/answer"),
            Some(json!({ "answer": "yes" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t
        .patch(
            A,
            &blocked,
            json!({ "status": "blocked", "blocked_reason": "waiting on decision" }),
        )
        .await;
    assert!(s.is_success(), "{v}");

    let sibling = t.task(A, "factory", "Active sibling").await;
    let sibling_ask = ask_on_task(&t, A, &sibling, "Sibling still open?").await;
    assert_eq!(
        t.ok("GET", "/v1/boards/factory", None, None).await["open_asks"],
        3
    );

    let (s, v) = t
        .patch(
            A,
            &blocked,
            json!({ "status": "dropped", "reason": "superseded" }),
        )
        .await;
    assert!(s.is_success(), "{v}");

    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{blocked_ask_1}"), None, None)
            .await["status"],
        "withdrawn"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{blocked_ask_2}"), None, None)
            .await["status"],
        "withdrawn"
    );
    assert_eq!(
        t.ok(
            "GET",
            &format!("/v1/asks/{answered_on_blocked}"),
            None,
            None
        )
        .await["status"],
        "answered"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{sibling_ask}"), None, None)
            .await["status"],
        "open"
    );
    assert_eq!(
        t.ok("GET", "/v1/boards/factory", None, None).await["open_asks"],
        1
    );

    // 2. Open task dropped directly by user records actor = "user" and withdraws its open ask.
    let version = t.get_task(&sibling).await["version"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{sibling}"),
            Some(json!({ "version": version, "status": "dropped", "reason": "no longer needed" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{sibling_ask}"), None, None)
            .await["status"],
        "withdrawn"
    );
    assert_eq!(
        t.ok("GET", "/v1/boards/factory", None, None).await["open_asks"],
        0
    );

    let withdrawn = ask_withdrawn_events(&t).await;
    assert_eq!(withdrawn.len(), 3, "{withdrawn:?}");
    assert_eq!(withdrawn[0]["actor"], A);
    assert_eq!(withdrawn[0]["task"], blocked);
    assert_eq!(withdrawn[0]["payload"]["id"], blocked_ask_1);
    assert_eq!(withdrawn[0]["payload"]["auto"], true);
    assert_eq!(withdrawn[0]["payload"]["cause"], "task_dropped");
    assert_eq!(withdrawn[0]["payload"]["task_status"], "dropped");

    assert_eq!(withdrawn[1]["actor"], A);
    assert_eq!(withdrawn[1]["payload"]["id"], blocked_ask_2);
    assert_eq!(withdrawn[1]["payload"]["cause"], "task_dropped");

    assert_eq!(withdrawn[2]["actor"], "user");
    assert_eq!(withdrawn[2]["task"], sibling);
    assert_eq!(withdrawn[2]["payload"]["id"], sibling_ask);
    assert_eq!(withdrawn[2]["payload"]["auto"], true);
    assert_eq!(withdrawn[2]["payload"]["cause"], "task_dropped");
    assert_eq!(withdrawn[2]["payload"]["task_status"], "dropped");
}

#[tokio::test]
async fn resolving_a_feedback_task_auto_withdraws_its_open_asks() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("board-feedback", &[]).await;
    let fb = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({ "about": "board", "text": "Spurious warning on retry" })),
        )
        .await;
    let fb_id = fb["task"]["id"].as_str().unwrap().to_owned();
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "board-feedback",
                "task": fb_id,
                "kind": "decision",
                "question": "Decline this report?",
                "options": ["yes", "no"],
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();

    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/feedback/{fb_id}/resolve"),
            Some(json!({ "kind": "declined", "reason": "expected behavior" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{ask_id}"), None, None).await["status"],
        "withdrawn"
    );
    let withdrawn = ask_withdrawn_events(&t).await;
    assert_eq!(withdrawn.len(), 1, "{withdrawn:?}");
    assert_eq!(withdrawn[0]["actor"], "user");
    assert_eq!(withdrawn[0]["task"], fb_id);
    assert_eq!(withdrawn[0]["payload"]["id"], ask_id);
    assert_eq!(withdrawn[0]["payload"]["auto"], true);
    assert_eq!(withdrawn[0]["payload"]["cause"], "task_done");
    assert_eq!(withdrawn[0]["payload"]["task_status"], "done");
}

#[tokio::test]
async fn the_approving_option_of_an_ask_applies_its_task_drop() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("dotfiles", &[REPO]).await;
    let task = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "dotfiles",
                "agent": A,
                "title": "Move local football-manager task",
                "origin": "user",
                "auto": false,
            })),
        )
        .await;
    let tid = task["id"].as_str().unwrap().to_owned();
    assert_eq!(task["origin"], "user");

    // Non-user PATCH status=dropped is still refused, with hint naming both ask --drop and approved drop.
    let ver = task["version"].as_i64().unwrap();
    let (s, err) = t
        .call(
            "PATCH",
            &format!("/v1/tasks/{tid}"),
            Some(A),
            Some(json!({
                "agent": A,
                "version": ver,
                "status": "dropped",
                "reason": "Moved to football-manager-1",
            })),
        )
        .await;
    assert_eq!((s.as_u16(), err["code"].as_str()), (403, Some("forbidden")));
    let next = err["next"].as_str().unwrap_or("");
    assert!(next.contains("--drop"), "{err}");
    assert!(next.contains("task_change"), "{err}");
    assert!(
        next.contains(&format!("board approved drop {tid}")),
        "{err}"
    );

    // Park the task in blocked, hold a lease, and open a second unrelated ask on it.
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{tid}"),
        Some(A),
        Some(json!({
            "agent": A,
            "version": ver,
            "status": "blocked",
            "blocked_reason": "waiting on drop approval",
        })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/leases",
        Some(A),
        Some(json!({
            "agent": A,
            "repo": REPO,
            "globs": ["src/**"],
            "task": tid,
        })),
    )
    .await;
    let other_ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "dotfiles",
                "task": tid,
                "kind": "decision",
                "question": "Earlier open ask",
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();

    // Create the ask carrying `task_change: { drop: true, reason }`.
    let (s, ask) = t
        .call(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "dotfiles",
                "task": tid,
                "kind": "action",
                "question": format!("Drop {tid}? Moved to football-manager-1."),
                "options": ["Keep in Icebox instead"],
                "task_change": {
                    "drop": true,
                    "reason": "Moved to football-manager-1",
                },
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ask}");
    let approving = format!("Apply: drop {tid}");
    assert_eq!(ask["options"], json!([approving, "Keep in Icebox instead"]));
    assert_eq!(
        ask["task_change"],
        json!({ "drop": true, "reason": "Moved to football-manager-1" })
    );
    let ask_id = ask["id"].as_i64().unwrap();
    // Asking alone does not drop the task.
    assert_eq!(t.get_task(&tid).await["status"], "blocked");

    // Answering with the exact approving option drops the task atomically.
    let (s, answered) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": approving })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{answered}");
    assert_eq!(answered["status"], "answered");

    let detail = t.ok("GET", &format!("/v1/tasks/{tid}"), None, None).await;
    assert_eq!(detail["task"]["status"], "dropped");
    assert_eq!(detail["task"]["blocked_reason"], serde_json::Value::Null);
    // Lease was released and the sibling open ask was auto-withdrawn while ask_id stayed answered.
    let leases = t
        .ok("GET", &format!("/v1/leases?task={tid}"), None, None)
        .await;
    assert_eq!(leases.as_array().unwrap().len(), 0, "{leases}");
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{other_ask_id}"), None, None)
            .await["status"],
        "withdrawn"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{ask_id}"), None, None).await["status"],
        "answered"
    );
    // Decision note recorded by the asking agent, and task_updated event records the full Trail Rule audit.
    let notes = detail["notes"].as_array().unwrap();
    assert!(
        notes.iter().any(|n| n["kind"] == "decision"
            && n["agent"] == A
            && n["text"] == "Moved to football-manager-1"),
        "{notes:?}"
    );
    let drop_ev = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_updated" && e["payload"]["to"] == "dropped")
        .expect("task_updated drop event");
    assert_eq!(drop_ev["actor"], "user");
    assert_eq!(drop_ev["payload"]["from"], "blocked");
    assert_eq!(drop_ev["payload"]["approved"], "ask");
    assert_eq!(drop_ev["payload"]["ask"], ask_id);
    assert_eq!(drop_ev["payload"]["agent"], A);
    assert_eq!(drop_ev["payload"]["reason"], "Moved to football-manager-1");

    // `/v1/updates` attributes direct-user ask drop cleanly to the user with the reason.
    let updates = t.as_user("GET", "/v1/updates", None).await.1;
    let dropped_item = updates["dropped"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["task"] == tid)
        .expect("dropped task in /v1/updates");
    assert_eq!(dropped_item["dropped_by"], serde_json::Value::Null);
    assert_eq!(dropped_item["reason"], "Moved to football-manager-1");
}

#[tokio::test]
async fn another_answer_to_an_ask_with_task_drop_leaves_task_unchanged() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let tid = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "factory",
                "agent": A,
                "title": "User task",
                "origin": "user",
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    for answer in [
        "Keep in Icebox",
        "yes",
        "Drop it",
        "Apply: drop factory-999",
    ] {
        let ask_id = t
            .ok(
                "POST",
                "/v1/asks",
                Some(A),
                Some(json!({
                    "agent": A,
                    "board": "factory",
                    "task": tid,
                    "kind": "action",
                    "question": "Drop?",
                    "options": ["Keep in Icebox"],
                    "task_change": { "drop": true },
                })),
            )
            .await["id"]
            .as_i64()
            .unwrap();
        let (s, v) = t
            .as_user(
                "POST",
                &format!("/v1/asks/{ask_id}/answer"),
                Some(json!({ "answer": answer })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{v}");
        assert_eq!(t.get_task(&tid).await["status"], "open", "{answer}");
    }

    // A plain ask without `task_change` whose caller option mimics `Apply: drop <id>` never drops.
    let approving = format!("Apply: drop {tid}");
    let plain_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "task": tid,
                "kind": "action",
                "question": "Drop?",
                "options": [approving],
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{plain_id}/answer"),
            Some(json!({ "answer": approving })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(t.get_task(&tid).await["status"], "open");
}

#[tokio::test]
async fn approved_ask_answer_applies_task_drop_with_said_and_device() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("dotfiles", &[]).await;
    let tid = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "dotfiles",
                "agent": A,
                "title": "Origin user task answered via approver",
                "origin": "user",
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "dotfiles",
                "task": tid,
                "kind": "action",
                "question": "Drop moved task?",
                "task_change": { "drop": true, "reason": "Moved to new board" },
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();

    // Provision a scoped `--approver` token (exact path used by Orca approver scripts).
    let approver = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "pro-approver", "approver": true })),
        )
        .await;
    assert_eq!(approver.0.as_u16(), 200, "{}", approver.1);
    let approver_bearer = format!("Bearer {}", approver.1["token"].as_str().unwrap());
    let (s, answered) = t
        .send(
            "POST",
            &format!("/v1/asks/{ask_id}/approved"),
            &[
                ("authorization", approver_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "Drop it, moved to football-manager-1",
                "answer": format!("Apply: drop {tid}"),
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{answered}");
    assert_eq!(t.get_task(&tid).await["status"], "dropped");

    let detail = t.ok("GET", &format!("/v1/tasks/{tid}"), None, None).await;
    let drop_ev = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_updated" && e["payload"]["to"] == "dropped")
        .expect("task_updated drop event");
    assert_eq!(drop_ev["actor"], A);
    assert_eq!(drop_ev["payload"]["approved"], "said");
    assert_eq!(drop_ev["payload"]["ask"], ask_id);
    assert_eq!(drop_ev["payload"]["agent"], A);
    assert_eq!(
        drop_ev["payload"]["said"],
        "Drop it, moved to football-manager-1"
    );
    assert_eq!(drop_ev["payload"]["device"], "pro-approver");
    assert_eq!(drop_ev["payload"]["reason"], "Moved to new board");
}

#[tokio::test]
async fn task_change_ask_validation_and_stale_closed_states() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let tid = t.task(A, "factory", "Task for validation").await;

    // Validation failures: missing task, empty task_change, both change & task_change,
    // Apply: option spoof, >7 options.
    for body in [
        json!({
            "agent": A, "board": "factory", "kind": "action", "question": "Drop?",
            "task_change": { "drop": true },
        }),
        json!({
            "agent": A, "board": "factory", "task": tid, "kind": "action", "question": "Drop?",
            "task_change": { "drop": false },
        }),
        json!({
            "agent": A, "board": "factory", "task": tid, "kind": "action", "question": "Both?",
            "change": { "parallel_tasks": 2 },
            "task_change": { "drop": true },
        }),
        json!({
            "agent": A, "board": "factory", "task": tid, "kind": "action", "question": "Spoof?",
            "options": ["Apply: keep it"],
            "task_change": { "drop": true },
        }),
        json!({
            "agent": A, "board": "factory", "task": tid, "kind": "action", "question": "Too many?",
            "options": ["1", "2", "3", "4", "5", "6", "7", "8"],
            "task_change": { "drop": true },
        }),
    ] {
        let (s, v) = t.call("POST", "/v1/asks", Some(A), Some(body)).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid")),
            "{v}"
        );
    }

    // Stale already-done task: ask created while open, then task finishes done before answer.
    // Picking Apply: drop must NOT overwrite done and must write a Trail Rule audit event.
    let done_tid = t.task(A, "factory", "Finishes before answer").await;
    let done_ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "task": done_tid,
                "kind": "action",
                "question": "Drop if obsolete?",
                "task_change": { "drop": true },
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    assert!(t.claim(A, &done_tid).await.0.is_success());
    // Note: completing `done_tid` auto-withdraws `done_ask_id`, so test attaching to closed
    // task directly AND test stale already-done by reopening? Wait: task_done refuses while
    // open ask exists if blocked, or withdraws open asks if doing! Verify closed-task creation
    // refusal directly:
    let (s, v) = t
        .done(
            A,
            &done_tid,
            json!([{ "kind": "check", "value": "ok", "exit_code": 0 }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{done_ask_id}"), None, None)
            .await["status"],
        "withdrawn"
    );
    let (s, v) = t
        .call(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "task": done_tid,
                "kind": "action",
                "question": "Drop closed task?",
                "task_change": { "drop": true },
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );

    // Defensive stale-state coverage: invoking `drop_from_ask` against an already-`done` task
    // leaves it `done` and records `skipped: "already_done"`, and against an already-`dropped`
    // task records `already_dropped: true`.
    let done_task_id: board_proto::TaskId = done_tid.parse().unwrap();
    let agent_id: board_proto::AgentId = A.parse().unwrap();
    let tc = board_proto::TaskChange {
        drop: true,
        reason: Some("late answer".to_owned()),
    };
    let still_done = t
        .state
        .write({
            let done_task_id = done_task_id.clone();
            let agent_id = agent_id.clone();
            let tc = tc.clone();
            move |cx| {
                crate::ops::tasks::drop_from_ask(
                    cx,
                    "user",
                    &done_task_id,
                    &tc,
                    crate::ops::tasks::DropApproval::Ask {
                        id: done_ask_id,
                        agent: &agent_id,
                    },
                )
            }
        })
        .await
        .expect("stale done drop_from_ask must not fail");
    assert_eq!(still_done.status, board_proto::TaskStatus::Done);
    let detail = t
        .ok("GET", &format!("/v1/tasks/{done_tid}"), None, None)
        .await;
    assert!(
        detail["history"].as_array().unwrap().iter().any(|e| {
            e["type"] == "task_updated"
                && e["payload"]["skipped"] == "already_done"
                && e["payload"]["ask"] == done_ask_id
        }),
        "{detail}"
    );

    let dropped_tid = t.task(A, "factory", "Already dropped task").await;
    let ver = t.get_task(&dropped_tid).await["version"].as_i64().unwrap();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{dropped_tid}"),
        Some(A),
        Some(json!({ "agent": A, "version": ver, "status": "dropped" })),
    )
    .await;
    let dropped_task_id: board_proto::TaskId = dropped_tid.parse().unwrap();
    let still_dropped = t
        .state
        .write({
            let dropped_task_id = dropped_task_id.clone();
            let agent_id = agent_id.clone();
            let tc = tc.clone();
            move |cx| {
                crate::ops::tasks::drop_from_ask(
                    cx,
                    "user",
                    &dropped_task_id,
                    &tc,
                    crate::ops::tasks::DropApproval::Ask {
                        id: done_ask_id,
                        agent: &agent_id,
                    },
                )
            }
        })
        .await
        .expect("already-dropped drop_from_ask must be idempotent");
    assert_eq!(still_dropped.status, board_proto::TaskStatus::Dropped);
    let detail = t
        .ok("GET", &format!("/v1/tasks/{dropped_tid}"), None, None)
        .await;
    assert!(
        detail["history"].as_array().unwrap().iter().any(|e| {
            e["type"] == "task_updated"
                && e["payload"]["already_dropped"] == true
                && e["payload"]["reason"] == "late answer"
        }),
        "{detail}"
    );
}

#[tokio::test]
async fn creating_an_ask_on_a_closed_task_is_refused_with_next_hint() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;

    // 1. Done task without task_change is refused with 400 invalid_transition + reopen hint.
    let done_tid = t.task(A, "factory", "Already finished").await;
    assert!(t.claim(A, &done_tid).await.0.is_success());
    let (s, v) = t
        .done(
            A,
            &done_tid,
            json!([{ "kind": "check", "value": "cargo test", "exit_code": 0 }]),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let (status, code, err) = t
        .fail(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "task": done_tid,
                "kind": "decision",
                "question": "Follow-up on done task?",
            })),
        )
        .await;
    assert_eq!(
        (status, code.as_str()),
        (400, "invalid_transition"),
        "{err}"
    );
    assert!(
        err["message"]
            .as_str()
            .is_some_and(|m| m.contains("done") && m.contains(&done_tid)),
        "{err}"
    );
    assert!(
        err["next"]
            .as_str()
            .is_some_and(|n| n.contains("status=open") && n.contains("without a task")),
        "{err}"
    );

    // 2. Dropped task without task_change is refused with 400 invalid_transition + reopen hint.
    let dropped_tid = t.task(A, "factory", "Already dropped").await;
    let ver = t.get_task(&dropped_tid).await["version"].as_i64().unwrap();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{dropped_tid}"),
        Some(A),
        Some(json!({ "agent": A, "version": ver, "status": "dropped" })),
    )
    .await;

    let (status, code, err) = t
        .fail(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "task": dropped_tid,
                "kind": "decision",
                "question": "Follow-up on dropped task?",
            })),
        )
        .await;
    assert_eq!(
        (status, code.as_str()),
        (400, "invalid_transition"),
        "{err}"
    );
    assert!(
        err["message"]
            .as_str()
            .is_some_and(|m| m.contains("dropped") && m.contains(&dropped_tid)),
        "{err}"
    );
    assert!(
        err["next"]
            .as_str()
            .is_some_and(|n| n.contains("status=open") && n.contains("without a task")),
        "{err}"
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM asks"), 0);

    // 3. Reopening the task allows creating an ask on it again, and board-level asks still work.
    let ver = t.get_task(&done_tid).await["version"].as_i64().unwrap();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{done_tid}"),
        Some(A),
        Some(json!({ "agent": A, "version": ver, "status": "open" })),
    )
    .await;
    let reopened_ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "task": done_tid,
                "kind": "decision",
                "question": "Now reopened?",
            })),
        )
        .await;
    assert_eq!(reopened_ask["status"], "open");
}

#[tokio::test]
async fn answer_inner_enforces_status_open_guard() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;

    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "kind": "decision",
                "question": "Raise parallel_tasks to 2?",
                "options": ["Keep at 1"],
                "change": { "parallel_tasks": 2 },
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();

    // Provision a scoped `--approver` token to exercise `answer_approved` -> `answer_inner`.
    let approver = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "guard-approver", "approver": true })),
        )
        .await;
    assert_eq!(approver.0.as_u16(), 200, "{}", approver.1);
    let approver_bearer = format!("Bearer {}", approver.1["token"].as_str().unwrap());

    // Simulate the ask leaving `open` AFTER `require_open` succeeds and BEFORE `answer_inner`'s
    // `UPDATE asks ... WHERE id = ?1 AND status = 'open'` executes (triggered by `touch_agent`).
    t.exec(&format!(
        "CREATE TRIGGER test_withdraw_before_answer AFTER UPDATE ON agents \
         WHEN NEW.id = '{A}' BEGIN \
             UPDATE asks SET status = 'withdrawn' WHERE id = {ask_id} AND status = 'open'; \
         END"
    ));

    let (s, err) = t
        .send(
            "POST",
            &format!("/v1/asks/{ask_id}/approved"),
            &[
                ("authorization", approver_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "Yes, bump parallel_tasks to 2",
                "answer": "Apply: parallel_tasks=2",
            })),
        )
        .await;
    t.exec("DROP TRIGGER test_withdraw_before_answer");

    assert_eq!(
        (s.as_u16(), err["code"].as_str()),
        (400, Some("invalid_transition")),
        "{err}"
    );
    assert!(
        err["message"]
            .as_str()
            .is_some_and(|m| m.contains("already withdrawn")),
        "expected SQL status='open' guard to detect in-tx withdrawal: {err}"
    );
    assert!(
        err["next"]
            .as_str()
            .is_some_and(|n| n.contains("/v1/asks?status=open")),
        "{err}"
    );

    // The SQL guard aborted the transaction (rolling back the trigger's change too),
    // preventing answering, emitting ask_answered, or applying the attached board change.
    let got = t.ok("GET", &format!("/v1/asks/{ask_id}"), None, None).await;
    assert_eq!(got["status"], "open", "{got}");
    assert!(got["answer"].is_null(), "{got}");
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["parallel_tasks"], 1, "{board}");
    let events = t.ok("GET", "/v1/events?since=0", None, None).await;
    assert!(
        events["events"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["type"] != "ask_answered"),
        "guard failure must not emit ask_answered: {events}"
    );

    // Withdrawing and then attempting to answer via both /answer and /approved is also refused.
    t.ok(
        "POST",
        &format!("/v1/asks/{ask_id}/withdraw"),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let (s, err) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "Apply: parallel_tasks=2" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), err["code"].as_str()),
        (400, Some("invalid_transition")),
        "{err}"
    );
    let (s, err) = t
        .send(
            "POST",
            &format!("/v1/asks/{ask_id}/approved"),
            &[
                ("authorization", approver_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "Yes, bump parallel_tasks to 2",
                "answer": "Apply: parallel_tasks=2",
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), err["code"].as_str()),
        (400, Some("invalid_transition")),
        "{err}"
    );
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{ask_id}"), None, None).await["status"],
        "withdrawn"
    );
    assert_eq!(
        t.ok("GET", "/v1/boards/factory", None, None).await["parallel_tasks"],
        1
    );
}
