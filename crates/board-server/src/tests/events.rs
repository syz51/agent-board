use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use futures_util::StreamExt;
use serde_json::{Value, json};
use tower::ServiceExt;

use super::T;

const A: &str = "t3:alpha";

#[tokio::test]
async fn event_pages_follow_since_limit_and_board() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.board("other", &[]).await;
    t.task(A, "factory", "One").await;
    t.task(A, "other", "Two").await;
    let all = t.ok("GET", "/v1/events", None, None).await;
    let seqs: Vec<i64> = all["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "{seqs:?}");
    assert_eq!(all["next_since"], *seqs.last().unwrap());
    assert_eq!(
        t.event_types(0).await,
        [
            "agent_registered",
            "board_created",
            "board_created",
            "board_joined",
            "task_created",
            "board_joined",
            "task_created",
        ]
    );

    let page = t.ok("GET", "/v1/events?since=0&limit=2", None, None).await;
    assert_eq!(page["events"].as_array().unwrap().len(), 2);
    assert_eq!(page["next_since"], seqs[1]);
    let rest = t
        .ok("GET", &format!("/v1/events?since={}", seqs[1]), None, None)
        .await;
    assert_eq!(rest["events"][0]["seq"], seqs[2]);

    let factory = t.ok("GET", "/v1/events?board=factory", None, None).await;
    let types: Vec<&str> = factory["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["type"].as_str().unwrap())
        .collect();
    assert_eq!(types, ["board_created", "board_joined", "task_created"]);
    assert_eq!(factory["events"][2]["payload"]["title"], "One");

    let empty = t.ok("GET", "/v1/events?since=9999", None, None).await;
    assert_eq!(
        (empty["events"].clone(), empty["next_since"].as_i64()),
        (json!([]), Some(9999))
    );
}

#[tokio::test]
async fn event_pages_support_rfc3339_since_and_latest() {
    use chrono::TimeDelta;

    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.board("other", &[]).await;
    t.board("empty", &[]).await;
    let old_task = t.task(A, "factory", "Old").await;

    t.advance(TimeDelta::hours(2));
    let t1 = t.state.now();
    let mid_task = t.task(A, "factory", "Mid").await;
    let other_task = t.task(A, "other", "Other").await;

    t.advance(TimeDelta::hours(2));
    let t2 = t.state.now();
    let new_task = t.task(A, "factory", "New").await;

    let all = t
        .ok("GET", "/v1/events?since=0&limit=100", None, None)
        .await;
    let all_events = all["events"].as_array().unwrap();
    let max_seq = all_events.last().unwrap()["seq"].as_i64().unwrap();
    let old_seq = all_events
        .iter()
        .find(|e| e["task"].as_str() == Some(old_task.as_str()))
        .unwrap()["seq"]
        .as_i64()
        .unwrap();
    let mid_seq = all_events
        .iter()
        .find(|e| e["task"].as_str() == Some(mid_task.as_str()))
        .unwrap()["seq"]
        .as_i64()
        .unwrap();
    let new_seq = all_events
        .iter()
        .find(|e| e["task"].as_str() == Some(new_task.as_str()))
        .unwrap()["seq"]
        .as_i64()
        .unwrap();

    // RFC 3339 `since` returns events with `at >= since` in ascending seq order, inclusive of boundary.
    let t1_str = t1.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let since_t1 = t
        .ok("GET", &format!("/v1/events?since={t1_str}"), None, None)
        .await;
    let since_t1_events = since_t1["events"].as_array().unwrap();
    assert!(
        since_t1_events
            .iter()
            .all(|e| e["seq"].as_i64().unwrap() >= mid_seq),
        "{since_t1}"
    );
    assert!(
        since_t1_events
            .iter()
            .any(|e| e["task"].as_str() == Some(mid_task.as_str())),
        "expected boundary event at t1: {since_t1}"
    );
    assert!(
        since_t1_events
            .iter()
            .any(|e| e["task"].as_str() == Some(other_task.as_str())),
        "{since_t1}"
    );
    assert!(
        since_t1_events
            .iter()
            .any(|e| e["task"].as_str() == Some(new_task.as_str())),
        "{since_t1}"
    );
    assert!(
        !since_t1_events
            .iter()
            .any(|e| e["task"].as_str() == Some(old_task.as_str())),
        "{since_t1}"
    );
    assert_eq!(since_t1["next_since"].as_i64(), Some(max_seq));

    // RFC 3339 `since` combines with `board`, `type`, and `limit` and paginates via `next_since`.
    let page1 = t
        .ok(
            "GET",
            &format!("/v1/events?board=factory&type=task_created&since={t1_str}&limit=1"),
            None,
            None,
        )
        .await;
    assert_eq!(page1["events"].as_array().unwrap().len(), 1);
    assert_eq!(page1["events"][0]["task"], json!(mid_task));
    assert_eq!(page1["next_since"].as_i64(), Some(mid_seq));
    let page2 = t
        .ok(
            "GET",
            &format!("/v1/events?board=factory&type=task_created&since={mid_seq}&limit=1"),
            None,
            None,
        )
        .await;
    assert_eq!(page2["events"].as_array().unwrap().len(), 1);
    assert_eq!(page2["events"][0]["task"], json!(new_task));
    assert_eq!(page2["next_since"].as_i64(), Some(new_seq));

    // Future RFC 3339 `since` matches no events and returns current head `max_seq` as `next_since`.
    let future = (t2 + TimeDelta::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let empty_at = t
        .ok("GET", &format!("/v1/events?since={future}"), None, None)
        .await;
    assert_eq!(empty_at["events"], json!([]));
    assert_eq!(empty_at["next_since"].as_i64(), Some(max_seq));

    // `latest=true` returns the newest `limit` events in ascending `seq` order.
    let latest_two = t
        .ok("GET", "/v1/events?latest=true&limit=2", None, None)
        .await;
    let latest_seqs: Vec<i64> = latest_two["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    let expected_tail: Vec<i64> = all_events[all_events.len() - 2..]
        .iter()
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    assert_eq!(latest_seqs, expected_tail);
    assert_eq!(latest_two["next_since"].as_i64(), Some(max_seq));

    // `latest=true` scoped to a board returns that board's newest events, not its oldest.
    let factory_latest = t
        .ok(
            "GET",
            "/v1/events?board=factory&type=task_created&latest=true&limit=2",
            None,
            None,
        )
        .await;
    let factory_tasks: Vec<&str> = factory_latest["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["task"].as_str().unwrap())
        .collect();
    assert_eq!(factory_tasks, [mid_task.as_str(), new_task.as_str()]);
    assert_eq!(factory_latest["next_since"].as_i64(), Some(new_seq));

    // `latest=true` on a board with no matching events returns head `max_seq`.
    let empty_latest = t
        .ok(
            "GET",
            "/v1/events?board=empty&type=task_created&latest=true&limit=5",
            None,
            None,
        )
        .await;
    assert_eq!(empty_latest["events"], json!([]));
    assert_eq!(empty_latest["next_since"].as_i64(), Some(max_seq));

    // `latest=true` combined with `since` returns the newest matching events after that point.
    let latest_since_at = t
        .ok(
            "GET",
            &format!(
                "/v1/events?board=factory&type=task_created&since={t1_str}&latest=true&limit=1"
            ),
            None,
            None,
        )
        .await;
    assert_eq!(latest_since_at["events"].as_array().unwrap().len(), 1);
    assert_eq!(latest_since_at["events"][0]["task"], json!(new_task));

    let latest_since_seq = t
        .ok(
            "GET",
            &format!(
                "/v1/events?board=factory&type=task_created&since={old_seq}&latest=true&limit=1"
            ),
            None,
            None,
        )
        .await;
    assert_eq!(latest_since_seq["events"][0]["task"], json!(new_task));

    let empty_latest_seq = t
        .ok(
            "GET",
            "/v1/events?since=9999&latest=true&limit=5",
            None,
            None,
        )
        .await;
    assert_eq!(empty_latest_seq["events"], json!([]));
    assert_eq!(empty_latest_seq["next_since"].as_i64(), Some(9999));

    // Invalid `since` returns 400 invalid with an actionable `next` hint.
    for bad in ["bogus", "-1", "2h"] {
        let (status, body) = t
            .send(
                "GET",
                &format!("/v1/events?since={bad}"),
                &[("authorization", &format!("Bearer {}", t.token))],
                None,
            )
            .await;
        assert_eq!(
            (status.as_u16(), body["code"].as_str()),
            (400, Some("invalid")),
            "bad={bad}: {body}"
        );
        assert!(
            body["next"].as_str().is_some_and(|n| !n.is_empty()),
            "{body}"
        );
    }

    // SSE rejects RFC 3339 `since` (without Last-Event-ID) and rejects `latest=true`.
    for uri in [
        format!("/v1/events?since={t1_str}"),
        "/v1/events?latest=true".to_owned(),
    ] {
        let (status, body) = t
            .send(
                "GET",
                &uri,
                &[
                    ("authorization", &format!("Bearer {}", t.token)),
                    ("accept", "text/event-stream"),
                ],
                None,
            )
            .await;
        assert_eq!(
            (status.as_u16(), body["code"].as_str()),
            (400, Some("invalid")),
            "uri={uri}: {body}"
        );
    }
}

/// Reads server-sent events from `body` until `count` have arrived.
async fn read_events(
    body: &mut (impl futures_util::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Unpin),
    buffer: &mut String,
    count: usize,
) -> Vec<(i64, Value)> {
    let mut out = Vec::new();
    while out.len() < count {
        while let Some(end) = buffer.find("\n\n") {
            let frame: String = buffer.drain(..end + 2).collect();
            let id = frame
                .lines()
                .find_map(|l| l.strip_prefix("id:"))
                .map(|v| v.trim().parse::<i64>().unwrap());
            let data = frame
                .lines()
                .find_map(|l| l.strip_prefix("data:"))
                .map(|v| serde_json::from_str::<Value>(v.trim()).unwrap());
            if let (Some(id), Some(data)) = (id, data) {
                out.push((id, data));
            }
        }
        if out.len() >= count {
            break;
        }
        let chunk = tokio::time::timeout(Duration::from_secs(5), body.next())
            .await
            .expect("an event within 5s")
            .expect("stream open")
            .unwrap();
        buffer.push_str(std::str::from_utf8(&chunk).unwrap());
    }
    out
}

#[tokio::test]
async fn event_stream_resumes_from_last_event_id() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.task(A, "factory", "One").await;
    t.task(A, "factory", "Two").await;
    let seqs: Vec<i64> = t.ok("GET", "/v1/events", None, None).await["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    assert_eq!(seqs.len(), 5);

    let request = Request::get("/v1/events?since=0")
        .header("authorization", format!("Bearer {}", t.token))
        .header("accept", "text/event-stream")
        .header("last-event-id", seqs[2].to_string())
        .body(Body::empty())
        .unwrap();
    let response = t.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status().as_u16(), 200);
    assert!(
        response.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    let mut body = response.into_body().into_data_stream();
    let mut buffer = String::new();

    // Last-Event-ID wins over since: the backlog starts after it.
    let backlog = read_events(&mut body, &mut buffer, 2).await;
    assert_eq!(
        backlog.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        seqs[3..]
    );
    assert_eq!(backlog[0].1["payload"]["title"], "One");
    assert_eq!(backlog[0].1["seq"], backlog[0].0);

    // Live events follow, once each.
    t.task(A, "factory", "Three").await;
    let live = read_events(&mut body, &mut buffer, 1).await;
    assert!(live[0].0 > seqs[4]);
    assert_eq!(live[0].1["payload"]["title"], "Three");

    // Shutdown ends the stream.
    t.state.shutdown();
    let end = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(chunk) = body.next().await {
            chunk.unwrap();
        }
    })
    .await;
    assert!(end.is_ok(), "the stream ends on shutdown");

    let (s, v) = t
        .send(
            "GET",
            "/v1/events",
            &[
                ("authorization", &format!("Bearer {}", t.token)),
                ("accept", "text/event-stream"),
                ("last-event-id", "abc"),
            ],
            None,
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
}

#[tokio::test]
async fn task_created_names_the_parent_when_set() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let root = t.task(A, "factory", "Root").await;
    let sub = t
        .task_with(
            A,
            json!({"board": "factory", "title": "Sub", "parent": root}),
        )
        .await;
    let page = t.ok("GET", "/v1/events?board=factory", None, None).await;
    let created: Vec<(&str, &Value)> = page["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "task_created")
        .map(|e| (e["task"].as_str().unwrap(), &e["payload"]))
        .collect();
    assert_eq!(created.len(), 2);
    assert_eq!(created[0].0, root);
    assert!(created[0].1.get("parent").is_none(), "{}", created[0].1);
    assert_eq!(created[1].0, sub);
    assert_eq!(created[1].1["parent"], json!(root));
}

#[tokio::test]
async fn history_past_the_stats_window_is_pruned_in_batches_keeping_the_newest_event() {
    use chrono::TimeDelta;

    use crate::ops::stats::{MAX_DAYS, PRUNE_BATCH};

    const B: &str = "t3:beta";
    let t = T::new();
    // A backlog of old events, more than two batches, and a refused claim. The first is
    // dated 30 days ahead (a clock that ran fast), so the first batch comes back short.
    t.state
        .write(move |cx| {
            cx.db.execute(
                "INSERT INTO events (at, board, actor, type, task, payload) \
                 VALUES (?1, NULL, 'user', 'board_created', NULL, '{}')",
                [cx.now_ms() + 30 * 86_400_000],
            )?;
            cx.db.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2500) \
                 INSERT INTO events (at, board, actor, type, task, payload) \
                 SELECT ?1, NULL, 'user', 'board_created', NULL, '{}' FROM n",
                [cx.now_ms()],
            )?;
            Ok(())
        })
        .await
        .unwrap();
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.board("factory", &[]).await;
    let task = t.task(A, "factory", "Old").await;
    assert!(t.claim(A, &task).await.0.is_success());
    assert_eq!(t.claim(B, &task).await.0.as_u16(), 409);

    t.advance(TimeDelta::days(200));
    let recent = t.count("SELECT MAX(seq) FROM events") + 1;
    t.task(A, "factory", "Recent").await;
    let max_seq = t.count("SELECT MAX(seq) FROM events");
    let kept = t.count(&format!(
        "SELECT COUNT(*) FROM events WHERE seq >= {recent}"
    ));

    // Inside the window nothing goes.
    t.advance(TimeDelta::days(i64::from(MAX_DAYS) - 200));
    assert_eq!(crate::prune_history(&t.state).await.unwrap(), (0, 0));

    // Past it, one transaction takes one batch, and a sweep takes the whole backlog.
    t.advance(TimeDelta::days(1));
    let old = t.count(&format!("SELECT COUNT(*) FROM events WHERE seq < {recent}")) - 1;
    assert!(old > 2 * PRUNE_BATCH as i64, "{old}");
    let batch = t
        .state
        .write(|cx| crate::ops::stats::prune_history(cx))
        .await
        .unwrap();
    assert_eq!(batch, (PRUNE_BATCH - 1, 1));
    let (events, refusals) = crate::prune_history(&t.state).await.unwrap();
    assert_eq!((events as i64 + PRUNE_BATCH as i64 - 1, refusals), (old, 0));
    assert_eq!(t.count("SELECT COUNT(*) FROM events"), kept + 1);
    assert_eq!(t.count("SELECT COUNT(*) FROM claim_refusals"), 0);
    assert_eq!(t.count("SELECT MAX(seq) FROM events"), max_seq);

    // Long after the last change, only the newest event stays, so the feed's position holds.
    t.advance(TimeDelta::days(400));
    crate::prune_history(&t.state).await.unwrap();
    assert_eq!(t.count("SELECT COUNT(*) FROM events"), 1);
    let health = t.ok("GET", "/healthz", None, None).await;
    assert_eq!(health["seq"], max_seq);
    let page = t
        .ok("GET", &format!("/v1/events?since={max_seq}"), None, None)
        .await;
    assert_eq!(page["events"], json!([]));
    t.task(A, "factory", "Next").await;
    assert!(t.count("SELECT MAX(seq) FROM events") > max_seq);
}

#[tokio::test]
async fn event_pages_and_stream_filter_by_type() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.board("other", &[]).await;
    let one = t.task(A, "factory", "One").await;
    let two = t.task(A, "factory", "Two").await;
    assert!(t.claim(A, &one).await.0.is_success());
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({"status": "paused"})),
    )
    .await;
    t.task(A, "other", "Three").await;

    // Single type filter returns only matching events.
    let updated = t
        .ok("GET", "/v1/events?type=board_updated", None, None)
        .await;
    let updated_events = updated["events"].as_array().unwrap();
    assert_eq!(updated_events.len(), 1);
    assert_eq!(updated_events[0]["type"], "board_updated");
    assert_eq!(updated_events[0]["board"], "factory");
    assert_eq!(updated_events[0]["payload"]["status"], "paused");

    // Comma-separated types filter combines with board, since, and limit.
    let multi = t
        .ok(
            "GET",
            "/v1/events?board=factory&type=task_created,board_updated",
            None,
            None,
        )
        .await;
    let multi_events = multi["events"].as_array().unwrap();
    let multi_types: Vec<&str> = multi_events
        .iter()
        .map(|e| e["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        multi_types,
        ["task_created", "task_created", "board_updated"]
    );
    assert_eq!(multi_events[0]["task"], one);
    assert_eq!(multi_events[1]["task"], two);

    let first_page = t
        .ok(
            "GET",
            "/v1/events?board=factory&type=task_created,board_updated&limit=2",
            None,
            None,
        )
        .await;
    assert_eq!(first_page["events"].as_array().unwrap().len(), 2);
    let next_since = first_page["next_since"].as_i64().unwrap();
    let second_page = t
        .ok(
            "GET",
            &format!(
                "/v1/events?board=factory&type=task_created,board_updated&since={next_since}&limit=2"
            ),
            None,
            None,
        )
        .await;
    let second_events = second_page["events"].as_array().unwrap();
    assert_eq!(second_events.len(), 1);
    assert_eq!(second_events[0]["type"], "board_updated");

    // Blank type filter is ignored (returns unfiltered events).
    let all_count = t.ok("GET", "/v1/events", None, None).await["events"]
        .as_array()
        .unwrap()
        .len();
    let blank_count = t.ok("GET", "/v1/events?type=", None, None).await["events"]
        .as_array()
        .unwrap()
        .len();
    assert_eq!(blank_count, all_count);

    // Unknown, invalid, or empty-segment types are refused with 400 invalid.
    for bad in ["bogus", "unknown", "board_updated,", ",board_updated"] {
        let (status, body) = t
            .send(
                "GET",
                &format!("/v1/events?type={bad}"),
                &[("authorization", &format!("Bearer {}", t.token))],
                None,
            )
            .await;
        assert_eq!(
            (status.as_u16(), body["code"].as_str()),
            (400, Some("invalid")),
            "bad={bad}: {body}"
        );
    }

    // SSE stream also honors type= for both backlog and live events.
    let request = Request::get("/v1/events?since=0&board=factory&type=board_updated")
        .header("authorization", format!("Bearer {}", t.token))
        .header("accept", "text/event-stream")
        .body(Body::empty())
        .unwrap();
    let response = t.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let mut body = response.into_body().into_data_stream();
    let mut buffer = String::new();

    let backlog = read_events(&mut body, &mut buffer, 1).await;
    assert_eq!(backlog[0].1["type"], "board_updated");
    assert_eq!(backlog[0].1["payload"]["status"], "paused");

    // A non-matching live event is skipped; a matching live event is delivered.
    t.task(A, "factory", "Ignored").await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({"status": "active"})),
    )
    .await;
    let live = read_events(&mut body, &mut buffer, 1).await;
    assert_eq!(live[0].1["type"], "board_updated");
    assert_eq!(live[0].1["payload"]["status"], "active");
    t.state.shutdown();
}

#[tokio::test]
async fn prune_operational_tables_bounds_runs_outcomes_wakes_evaluations_and_ended_agents() {
    use chrono::TimeDelta;

    use crate::ops::stats::{
        ENDED_AGENTS_RETENTION_DAYS, MAX_DAYS, PrunedOperational, STICKY_WAKES_RETENTION_DAYS,
    };

    let t = T::new();
    t.board("factory", &[]).await;
    t.register("t3:old-ended", None, None).await;
    t.register("t3:old-owner", None, None).await;
    t.register("t3:active", None, None).await;
    t.register("dispatch:mac", None, None).await;

    // `t3:old-owner` owns a task so it must NOT be pruned even after ending.
    let owned_task = t.task("t3:old-owner", "factory", "Owned task").await;
    assert!(t.claim("t3:old-owner", &owned_task).await.0.is_success());

    let t0 = t.state.now().timestamp_millis();
    // Mark old agents as ended (keep `t3:active` running) and insert FK-dependent rows,
    // runs, run_outcomes, sticky_wakes, and scheduler_evaluations at t0.
    t.state
        .write(move |cx| {
            for agent in ["t3:old-ended", "t3:old-owner", "dispatch:mac"] {
                cx.db.execute(
                    "UPDATE agents SET state = 'ended', last_seen = ?1 WHERE id = ?2",
                    rusqlite::params![t0, agent],
                )?;
                cx.db.execute(
                    "UPDATE runs SET state = 'succeeded', ended_at = ?1, updated_at = ?1 WHERE agent_id = ?2",
                    rusqlite::params![t0, agent],
                )?;
            }
            cx.db.execute(
                "INSERT INTO board_members (board, agent, joined_at) VALUES ('factory', 't3:old-ended', ?1)",
                [t0],
            )?;
            cx.db.execute(
                "INSERT INTO handoffs (agent, now, next, blockers, version, updated_at) VALUES ('t3:old-ended', 'done', 'nothing', '', 1, ?1)",
                [t0],
            )?;
            cx.db.execute(
                "INSERT INTO touches (agent, repo, path, at) VALUES ('t3:old-ended', 'repo', 'a.rs', ?1)",
                [t0],
            )?;
            // Terminal run + outcome (will age past MAX_DAYS).
            cx.db.execute(
                "INSERT INTO runs (id, board, kind, origin, device, runner, state, created_at, ended_at, updated_at) \
                 VALUES ('run-old-term', 'factory', 'worker', 'managed', 'mac', 'acp', 'succeeded', ?1, ?1, ?1)",
                [t0],
            )?;
            cx.db.execute(
                "INSERT INTO run_outcomes (run_id, board, kind, terminal_state, recorded_at) \
                 VALUES ('run-old-term', 'factory', 'worker', 'succeeded', ?1)",
                [t0],
            )?;
            // Active run (must never be pruned regardless of age).
            cx.db.execute(
                "INSERT INTO runs (id, board, kind, origin, device, runner, state, created_at, updated_at) \
                 VALUES ('run-active', 'factory', 'worker', 'managed', 'mac', 'acp', 'running', ?1, ?1)",
                [t0],
            )?;
            // Delivered sticky wake, expired sticky wake, and pending sticky wake.
            cx.db.execute(
                "INSERT INTO sticky_wakes (run_id, agent_id, device, kind, payload_json, created_at, delivered_at) \
                 VALUES ('run-active', 't3:active', 'mac', 'steer', '{}', ?1, ?1)",
                [t0],
            )?;
            cx.db.execute(
                "INSERT INTO sticky_wakes (run_id, agent_id, device, kind, payload_json, created_at, expires_at) \
                 VALUES ('run-active', 't3:active', 'mac', 'steer', '{}', ?1, ?1)",
                [t0],
            )?;
            cx.db.execute(
                "INSERT INTO sticky_wakes (run_id, agent_id, device, kind, payload_json, created_at) \
                 VALUES ('run-active', 't3:active', 'mac', 'steer', '{}', ?1)",
                [t0],
            )?;
            // Two old scheduler evaluations: newest must always survive.
            for idx in 0..2 {
                cx.db.execute(
                    "INSERT INTO scheduler_evaluations (evaluated_at, mode, decision, baseline_policy_version, window_days, sample_runs, sample_tasks, reason) \
                     VALUES (?1, 'shadow', 'keep', 'v1', 7, 10, 5, 'test')",
                    [t0 + idx],
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();

    // After STICKY_WAKES_RETENTION_DAYS + 1: only delivered/expired sticky wakes are pruned.
    t.advance(TimeDelta::days(STICKY_WAKES_RETENTION_DAYS + 1));
    let p1 = t
        .state
        .write(|cx| crate::ops::stats::prune_operational_tables(cx))
        .await
        .unwrap();
    assert_eq!(
        p1,
        PrunedOperational {
            sticky_wakes: 2,
            run_outcomes: 0,
            runs: 0,
            scheduler_evaluations: 0,
            agents: 0,
        }
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM sticky_wakes"), 1);

    // After ENDED_AGENTS_RETENTION_DAYS + 1: only `t3:old-ended` is pruned (owner, active, dispatch survive).
    t.advance(TimeDelta::days(
        ENDED_AGENTS_RETENTION_DAYS - STICKY_WAKES_RETENTION_DAYS,
    ));
    let p2 = t
        .state
        .write(|cx| crate::ops::stats::prune_operational_tables(cx))
        .await
        .unwrap();
    assert_eq!(p2.agents, 1);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM agents WHERE id = 't3:old-ended'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM agents WHERE id = 't3:old-owner'"),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM agents WHERE id = 't3:active'"),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM agents WHERE id = 'dispatch:mac'"),
        1
    );

    // After MAX_DAYS + 1: old terminal runs, outcome, and older evaluation are pruned;
    // active runs and newest scheduler evaluation stay.
    t.advance(TimeDelta::days(i64::from(MAX_DAYS)));
    let p3 = t
        .state
        .write(|cx| crate::ops::stats::prune_operational_tables(cx))
        .await
        .unwrap();
    assert_eq!(p3.sticky_wakes, 0);
    assert_eq!(p3.run_outcomes, 1);
    assert!(
        p3.runs >= 1,
        "expected old terminal runs pruned, got {p3:?}"
    );
    assert_eq!(p3.scheduler_evaluations, 1);
    assert_eq!(p3.agents, 0);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM runs WHERE id = 'run-old-term'"),
        0
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM runs WHERE id = 'run-active'"),
        1
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM run_outcomes"), 0);
    assert_eq!(t.count("SELECT COUNT(*) FROM scheduler_evaluations"), 1);
}

#[tokio::test]
async fn event_pages_clamp_limit_at_max_and_page_with_before() {
    let t = T::new();
    let total = 1_250usize;
    t.state
        .write(move |cx| {
            cx.db.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?2) \
                 INSERT INTO events (at, board, actor, type, task, payload) \
                 SELECT ?1 + i, 'factory', 'user', 'task_created', NULL, json_object('n', i) FROM n",
                rusqlite::params![cx.now_ms(), total as i64],
            )?;
            Ok(())
        })
        .await
        .unwrap();

    // Limit above 1000 is clamped to 1000 (not refused) and pages forward through `next_since`.
    let page1 = t
        .ok("GET", "/v1/events?since=0&limit=5000", None, None)
        .await;
    let ev1 = page1["events"].as_array().unwrap();
    assert_eq!(ev1.len(), board_proto::EVENTS_LIMIT_MAX as usize);
    let next = page1["next_since"].as_i64().unwrap();
    assert_eq!(next, ev1.last().unwrap()["seq"].as_i64().unwrap());

    let page2 = t
        .ok(
            "GET",
            &format!("/v1/events?since={next}&limit=5000"),
            None,
            None,
        )
        .await;
    let ev2 = page2["events"].as_array().unwrap();
    assert_eq!(ev2.len(), total - board_proto::EVENTS_LIMIT_MAX as usize);
    assert!(ev2.first().unwrap()["seq"].as_i64().unwrap() > next);

    // `latest=true` also clamps at 1000 and pages backward with `before=<oldest_seq>`.
    let latest1 = t
        .ok("GET", "/v1/events?latest=true&limit=5000", None, None)
        .await;
    let lev1 = latest1["events"].as_array().unwrap();
    assert_eq!(lev1.len(), board_proto::EVENTS_LIMIT_MAX as usize);
    let oldest_seq = lev1.first().unwrap()["seq"].as_i64().unwrap();
    let head_seq = lev1.last().unwrap()["seq"].as_i64().unwrap();
    assert_eq!(latest1["next_since"].as_i64(), Some(head_seq));
    assert_eq!(lev1.last().unwrap()["payload"]["n"].as_i64(), Some(1_250));

    let latest2 = t
        .ok(
            "GET",
            &format!("/v1/events?latest=true&before={oldest_seq}&limit=5000"),
            None,
            None,
        )
        .await;
    let lev2 = latest2["events"].as_array().unwrap();
    assert_eq!(lev2.len(), total - board_proto::EVENTS_LIMIT_MAX as usize);
    assert_eq!(lev2.first().unwrap()["payload"]["n"].as_i64(), Some(1));
    assert!(lev2.last().unwrap()["seq"].as_i64().unwrap() < oldest_seq);
    assert!(
        lev2.windows(2)
            .all(|w| w[0]["seq"].as_i64().unwrap() < w[1]["seq"].as_i64().unwrap())
    );

    // Invalid `before` values return 400 invalid with an actionable `next` hint.
    for bad in ["bogus", "-1", "2026-01-01T00:00:00Z"] {
        let (status, body) = t
            .send(
                "GET",
                &format!("/v1/events?before={bad}"),
                &[("authorization", &format!("Bearer {}", t.token))],
                None,
            )
            .await;
        assert_eq!(
            (status.as_u16(), body["code"].as_str()),
            (400, Some("invalid")),
            "bad={bad}: {body}"
        );
        assert!(
            body["next"].as_str().is_some_and(|n| !n.is_empty()),
            "{body}"
        );
    }

    // SSE rejects `before`.
    let (status, body) = t
        .send(
            "GET",
            "/v1/events?before=10",
            &[
                ("authorization", &format!("Bearer {}", t.token)),
                ("accept", "text/event-stream"),
            ],
            None,
        )
        .await;
    assert_eq!(
        (status.as_u16(), body["code"].as_str()),
        (400, Some("invalid")),
        "{body}"
    );
    assert!(
        body["next"].as_str().is_some_and(|n| !n.is_empty()),
        "{body}"
    );
}
