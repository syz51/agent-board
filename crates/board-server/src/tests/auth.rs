use serde_json::json;

use super::{T, USER};

const A: &str = "t3:alpha";

#[tokio::test]
async fn requests_without_credentials_are_refused() {
    let t = T::new();
    let (s, v) = t.send("GET", "/v1/boards", &[], None).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (401, Some("unauthorized"))
    );
    assert!(v["next"].as_str().unwrap().contains("Bearer"));
    let (s, v) = t
        .send(
            "GET",
            "/v1/boards",
            &[("authorization", "Bearer not-a-token")],
            None,
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (401, Some("unauthorized"))
    );
    let (s, _) = t
        .send("GET", "/v1/boards", &[("authorization", "Basic abc")], None)
        .await;
    assert_eq!(s.as_u16(), 401);
    // Health needs no credentials.
    let (s, v) = t.send("GET", "/healthz", &[], None).await;
    assert_eq!((s.as_u16(), v["ok"].as_bool()), (200, Some(true)));
}

#[tokio::test]
async fn revoked_tokens_stop_working() {
    let t = T::new();
    let created = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "laptop" })),
        )
        .await
        .1;
    let token = created["token"].as_str().unwrap().to_owned();
    assert_eq!(token.len(), 64);
    let bearer = format!("Bearer {token}");
    let (s, _) = t
        .send(
            "GET",
            "/v1/boards",
            &[("authorization", bearer.as_str())],
            None,
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let list = t.as_user("GET", "/v1/admin/devices", None).await.1;
    let names: Vec<&str> = list
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["laptop", "mac", "phone"]);
    assert!(
        !list.to_string().contains(&token),
        "tokens are never listed"
    );

    let (s, _) = t.as_user("DELETE", "/v1/admin/devices/laptop", None).await;
    assert_eq!(s.as_u16(), 204);
    let (s, v) = t
        .send(
            "GET",
            "/v1/boards",
            &[("authorization", bearer.as_str())],
            None,
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (401, Some("unauthorized"))
    );
    let (s, _) = t.as_user("DELETE", "/v1/admin/devices/laptop", None).await;
    assert_eq!(s.as_u16(), 404);
    // A revoked name can be reused with a new token.
    let again = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "laptop" })),
        )
        .await
        .1;
    assert_ne!(again["token"], created["token"]);
    let (s, _) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "laptop" })),
        )
        .await;
    assert_eq!(s.as_u16(), 400);
}

#[tokio::test]
async fn identity_header_is_trusted_only_for_configured_users() {
    let t = T::new();
    let (s, _) = t
        .send("GET", "/v1/boards", &[("tailscale-user-login", USER)], None)
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, v) = t
        .send(
            "GET",
            "/v1/boards",
            &[("tailscale-user-login", "stranger@example.com")],
            None,
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    // The user may call user-only endpoints through the header.
    let (s, _) = t
        .send(
            "GET",
            "/v1/admin/devices",
            &[("tailscale-user-login", USER)],
            None,
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let untrusting = T::with(|c| c.trust_identity_header = false);
    let (s, v) = untrusting
        .send("GET", "/v1/boards", &[("tailscale-user-login", USER)], None)
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (401, Some("unauthorized"))
    );
}

#[tokio::test]
async fn user_only_endpoints_refuse_device_tokens() {
    let t = T::new();
    let (s, v) = t
        .call(
            "POST",
            "/v1/admin/devices",
            None,
            Some(json!({ "name": "evil" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    let (s, _) = t.call("GET", "/v1/admin/devices", None, None).await;
    assert_eq!(s.as_u16(), 403);
    let (s, _) = t
        .call("DELETE", "/v1/admin/devices/phone", None, None)
        .await;
    assert_eq!(s.as_u16(), 403);
}

#[tokio::test]
async fn agent_header_must_match_body_agent() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let body = json!({ "agent": A, "board": "factory", "title": "Mine" });
    let (s, v) = t
        .call("POST", "/v1/tasks", Some("t3:mallory"), Some(body.clone()))
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    assert!(v["next"].as_str().unwrap().contains("X-Board-Agent"));
    let (s, v) = t.call("POST", "/v1/tasks", None, Some(body)).await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
    let (s, v) = t
        .call(
            "POST",
            "/v1/agents",
            Some("t3:mallory"),
            Some(json!({
                "id": A, "runtime": "claude", "device": "mac",
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 403, "{v}");
    let (s, _) = t
        .call(
            "PUT",
            &format!("/v1/agents/{A}/handoff"),
            Some("t3:mallory"),
            Some(json!({
                "now": "x", "next": "y",
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 403);
    let (s, v) = t
        .send(
            "GET",
            "/v1/boards",
            &[
                ("authorization", &format!("Bearer {}", t.token)),
                ("x-board-agent", "gpt:1"),
            ],
            None,
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
}

#[tokio::test]
async fn unknown_endpoints_and_bad_bodies_answer_with_api_errors() {
    let t = T::new();
    let (s, v) = t.call("GET", "/v1/nothing", None, None).await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (404, Some("not_found")));
    let (s, v) = t
        .call(
            "POST",
            "/v1/boards",
            None,
            Some(json!({ "slug": "Bad Slug", "title": "x" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
    assert!(v["message"].as_str().unwrap().contains("board slug"), "{v}");
}

#[tokio::test]
async fn health_and_every_answer_name_the_build() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt as _;

    let t = T::with(|c| {
        c.commit = "0123456789ab".into();
        c.built = "1762588800".into();
    });
    let (s, v) = t.send("GET", "/healthz", &[], None).await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(v["version"], board_proto::VERSION);
    assert_eq!(v["commit"], "0123456789ab");
    assert_eq!(v["schema_version"], crate::db::MIGRATIONS.len(), "{v}");

    // Answers and refusals alike carry the build headers.
    for path in ["/healthz", "/v1/boards"] {
        let req = Request::builder().uri(path).body(Body::empty()).unwrap();
        let resp = t.app.clone().oneshot(req).await.unwrap();
        let headers = resp.headers();
        assert_eq!(
            (
                headers[board_proto::VERSION_HEADER].to_str().unwrap(),
                headers[board_proto::COMMIT_HEADER].to_str().unwrap(),
                headers[board_proto::BUILT_HEADER].to_str().unwrap()
            ),
            (board_proto::VERSION, "0123456789ab", "1762588800"),
            "{path}"
        );
    }

    // A server started without a commit or stamp reports `unknown`.
    let t = T::new();
    assert_eq!(
        t.ok("GET", "/healthz", None, None).await["commit"],
        "unknown"
    );
    let req = Request::builder()
        .uri("/healthz")
        .body(Body::empty())
        .unwrap();
    let resp = t.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.headers()[board_proto::BUILT_HEADER], "unknown");
}

#[tokio::test]
async fn browser_user_session_can_patch_tasks_with_user_or_omitted_agent() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let t1 = t.task(A, "factory", "First task").await;
    let t2 = t.task(A, "factory", "Second task").await;
    let t3 = t.task(A, "factory", "Third task").await;
    let t4 = t.task(A, "factory", "Owned doing task").await;
    assert_eq!(t.claim(A, &t4).await.0.as_u16(), 200);

    let user_headers = [("tailscale-user-login", USER)];

    // Pin rank with `agent: "user"` (matching Web UI payload, no `X-Board-Agent`).
    let v1 = t.get_task(&t1).await["version"].as_i64().unwrap();
    let (s, patched) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t1}"),
            &user_headers,
            Some(json!({ "agent": "user", "version": v1, "rank": 1 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{patched}");
    assert_eq!(patched["rank"], 1);

    // Relative rank with `agent` omitted shifts `t1` down; both events attribute to `"user"`.
    let v2 = t.get_task(&t2).await["version"].as_i64().unwrap();
    let (s, patched) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t2}"),
            &user_headers,
            Some(json!({ "version": v2, "before": t1 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{patched}");
    assert_eq!(patched["rank"], 1);
    assert_eq!(t.get_task(&t1).await["rank"], 2);

    // Priority change with `agent: "user"`.
    let v1 = t.get_task(&t1).await["version"].as_i64().unwrap();
    let (s, patched) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t1}"),
            &user_headers,
            Some(json!({ "agent": "user", "version": v1, "priority": "p1" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{patched}");
    assert_eq!(patched["priority"], "p1");
    assert!(patched.get("rank").is_none(), "{patched}");

    // Cool into Icebox with `agent` omitted, then revive with `agent: "user"`.
    let v1 = patched["version"].as_i64().unwrap();
    let (s, cooled) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t1}"),
            &user_headers,
            Some(json!({ "version": v1, "cooled": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{cooled}");
    assert!(cooled["cooled_at"].is_string(), "{cooled}");
    assert_eq!(cooled["ready"], false);

    let v1 = cooled["version"].as_i64().unwrap();
    let (s, revived) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t1}"),
            &user_headers,
            Some(json!({ "agent": "user", "version": v1, "cooled": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{revived}");
    assert!(revived.get("cooled_at").is_none(), "{revived}");
    assert_eq!(revived["ready"], true);

    // Drop with reason (`agent: "user"`), then send a late reason on the already-dropped task
    // (`agent` omitted). `GET /v1/tasks/{id}` stays 200 OK and history records both with `"user"`.
    let v3 = t.get_task(&t3).await["version"].as_i64().unwrap();
    let (s, dropped) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t3}"),
            &user_headers,
            Some(json!({
                "agent": "user",
                "version": v3,
                "status": "dropped",
                "reason": "No longer needed"
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{dropped}");
    assert_eq!(dropped["status"], "dropped");

    let v3 = dropped["version"].as_i64().unwrap();
    let (s, late) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t3}"),
            &user_headers,
            Some(json!({
                "version": v3,
                "status": "dropped",
                "reason": "Superseded by v2"
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{late}");

    let detail = t.ok("GET", &format!("/v1/tasks/{t3}"), None, None).await;
    let history = detail["history"].as_array().unwrap();
    let drop_events: Vec<&serde_json::Value> = history
        .iter()
        .filter(|e| e["type"] == "task_updated")
        .collect();
    assert_eq!(drop_events.len(), 2, "{history:?}");
    assert_eq!(drop_events[0]["actor"], "user");
    assert_eq!(drop_events[0]["payload"]["to"], "dropped");
    assert_eq!(drop_events[0]["payload"]["reason"], "No longer needed");
    assert_eq!(drop_events[1]["actor"], "user");
    assert_eq!(drop_events[1]["payload"]["fields"], json!(["reason"]));
    assert_eq!(drop_events[1]["payload"]["reason"], "Superseded by v2");

    // Browser user can drop an agent-owned doing task without `X-Board-Agent`.
    let v4 = t.get_task(&t4).await["version"].as_i64().unwrap();
    let (s, dropped_owned) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t4}"),
            &user_headers,
            Some(json!({
                "agent": "user",
                "version": v4,
                "status": "dropped",
                "reason": "Cancelled by operator"
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{dropped_owned}");
    assert_eq!(dropped_owned["status"], "dropped");

    // Moving a blocked task to `doing` as `"user"` requires naming a live agent `owner`.
    let v2 = t.get_task(&t2).await["version"].as_i64().unwrap();
    let (s, blocked) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t2}"),
            &user_headers,
            Some(json!({
                "version": v2,
                "status": "blocked",
                "blocked_reason": "waiting"
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{blocked}");
    let v2 = blocked["version"].as_i64().unwrap();
    let (s, refused) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t2}"),
            &user_headers,
            Some(json!({ "agent": "user", "version": v2, "status": "doing" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), refused["code"].as_str()),
        (400, Some("invalid")),
        "{refused}"
    );
    let (s, assigned) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{t2}"),
            &user_headers,
            Some(json!({ "agent": "user", "version": v2, "status": "doing", "owner": A })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{assigned}");
    assert_eq!(assigned["status"], "doing");
    assert_eq!(assigned["owner"], A);

    // Every `task_updated` event on `t1` was attributed to `"user"`.
    let detail_t1 = t.ok("GET", &format!("/v1/tasks/{t1}"), None, None).await;
    let actors: Vec<&str> = detail_t1["history"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "task_updated")
        .map(|e| e["actor"].as_str().unwrap())
        .collect();
    assert!(!actors.is_empty());
    assert!(actors.iter().all(|a| *a == "user"), "{actors:?}");

    // `--user` bearer token without `X-Board-Agent` also succeeds as `"user"`.
    let v1 = t.get_task(&t1).await["version"].as_i64().unwrap();
    let (s, by_token) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{t1}"),
            Some(json!({ "version": v1, "priority": "p2" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{by_token}");
    assert_eq!(by_token["priority"], "p2");

    // Browser user sending a conflicting `X-Board-Agent` with `agent: "user"` or omitted is refused.
    let v1 = by_token["version"].as_i64().unwrap();
    for body in [
        json!({ "agent": "user", "version": v1, "priority": "p3" }),
        json!({ "version": v1, "priority": "p3" }),
    ] {
        let (s, err) = t
            .send(
                "PATCH",
                &format!("/v1/tasks/{t1}"),
                &[("tailscale-user-login", USER), ("x-board-agent", A)],
                Some(body),
            )
            .await;
        assert_eq!(
            (s.as_u16(), err["code"].as_str()),
            (403, Some("forbidden")),
            "{err}"
        );
    }
}

#[tokio::test]
async fn browser_user_session_can_rank_board_tasks_with_user_or_omitted_agent() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let t1 = t.task(A, "factory", "One").await;
    let t2 = t.task(A, "factory", "Two").await;
    let t3 = t.task(A, "factory", "Three").await;

    let user_headers = [("tailscale-user-login", USER)];

    // Rank with `agent: "user"` and no `X-Board-Agent`.
    let (s, ranked) = t
        .send(
            "POST",
            "/v1/boards/factory/rank",
            &user_headers,
            Some(json!({ "agent": "user", "tasks": [t3, t1], "clear_others": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ranked}");
    assert_eq!(ranked["tasks"][0]["id"], t3);
    assert_eq!(ranked["tasks"][0]["rank"], 1);
    assert_eq!(ranked["tasks"][1]["id"], t1);
    assert_eq!(ranked["tasks"][1]["rank"], 2);

    // Rank with `agent` omitted and `clear_others: true`.
    let (s, ranked) = t
        .send(
            "POST",
            "/v1/boards/factory/rank",
            &user_headers,
            Some(json!({ "tasks": [t2], "clear_others": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ranked}");
    assert_eq!(ranked["tasks"][0]["id"], t2);
    assert_eq!(ranked["tasks"][0]["rank"], 1);
    assert!(t.get_task(&t1).await.get("rank").is_none());
    assert!(t.get_task(&t3).await.get("rank").is_none());

    // All rank-update events were attributed to `"user"`.
    for id in [&t1, &t2, &t3] {
        let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
        let actors: Vec<&str> = detail["history"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["type"] == "task_updated")
            .map(|e| e["actor"].as_str().unwrap())
            .collect();
        assert!(!actors.is_empty(), "{id}: {detail}");
        assert!(actors.iter().all(|a| *a == "user"), "{id}: {actors:?}");
    }

    // Browser user sending a conflicting `X-Board-Agent` is refused.
    for body in [
        json!({ "agent": "user", "tasks": [t1] }),
        json!({ "tasks": [t1] }),
    ] {
        let (s, err) = t
            .send(
                "POST",
                "/v1/boards/factory/rank",
                &[("tailscale-user-login", USER), ("x-board-agent", A)],
                Some(body),
            )
            .await;
        assert_eq!(
            (s.as_u16(), err["code"].as_str()),
            (403, Some("forbidden")),
            "{err}"
        );
    }
}

#[tokio::test]
async fn device_token_still_requires_valid_agent_and_matching_header_on_patch_and_rank() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let t1 = t.task(A, "factory", "Guarded").await;
    let v1 = t.get_task(&t1).await["version"].as_i64().unwrap();

    // PATCH /v1/tasks/{id}: device token cannot use `agent: "user"`, omit `agent`, omit
    // `X-Board-Agent`, mismatch `X-Board-Agent`, or send an invalid agent id.
    let patch_cases = [
        (
            None,
            json!({ "agent": "user", "version": v1, "priority": "p1" }),
            403,
            "forbidden",
        ),
        (
            Some(A),
            json!({ "agent": "user", "version": v1, "priority": "p1" }),
            403,
            "forbidden",
        ),
        (
            None,
            json!({ "version": v1, "priority": "p1" }),
            400,
            "invalid",
        ),
        (
            Some(A),
            json!({ "version": v1, "priority": "p1" }),
            400,
            "invalid",
        ),
        (
            None,
            json!({ "agent": A, "version": v1, "priority": "p1" }),
            400,
            "invalid",
        ),
        (
            Some("t3:other"),
            json!({ "agent": A, "version": v1, "priority": "p1" }),
            403,
            "forbidden",
        ),
        (
            Some(A),
            json!({ "agent": "not-an-agent", "version": v1, "priority": "p1" }),
            400,
            "invalid",
        ),
    ];
    for (header, body, expected_status, expected_code) in patch_cases {
        let (s, err) = t
            .call("PATCH", &format!("/v1/tasks/{t1}"), header, Some(body))
            .await;
        assert_eq!(
            (s.as_u16(), err["code"].as_str()),
            (expected_status, Some(expected_code)),
            "PATCH header={header:?}: {err}"
        );
    }

    // POST /v1/boards/{slug}/rank: same strict device-token enforcement.
    let rank_cases = [
        (
            None,
            json!({ "agent": "user", "tasks": [t1] }),
            403,
            "forbidden",
        ),
        (
            Some(A),
            json!({ "agent": "user", "tasks": [t1] }),
            403,
            "forbidden",
        ),
        (None, json!({ "tasks": [t1] }), 400, "invalid"),
        (Some(A), json!({ "tasks": [t1] }), 400, "invalid"),
        (None, json!({ "agent": A, "tasks": [t1] }), 400, "invalid"),
        (
            Some("t3:other"),
            json!({ "agent": A, "tasks": [t1] }),
            403,
            "forbidden",
        ),
        (
            Some(A),
            json!({ "agent": "gpt:1", "tasks": [t1] }),
            400,
            "invalid",
        ),
    ];
    for (header, body, expected_status, expected_code) in rank_cases {
        let (s, err) = t
            .call("POST", "/v1/boards/factory/rank", header, Some(body))
            .await;
        assert_eq!(
            (s.as_u16(), err["code"].as_str()),
            (expected_status, Some(expected_code)),
            "RANK header={header:?}: {err}"
        );
    }

    // Valid device-token call with matching `X-Board-Agent` and `AgentId` succeeds as that agent.
    let (s, ok_patch) = t
        .call(
            "PATCH",
            &format!("/v1/tasks/{t1}"),
            Some(A),
            Some(json!({ "agent": A, "version": v1, "priority": "p1" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ok_patch}");
    let (s, ok_rank) = t
        .call(
            "POST",
            "/v1/boards/factory/rank",
            Some(A),
            Some(json!({ "agent": A, "tasks": [t1] })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ok_rank}");
    let detail = t.ok("GET", &format!("/v1/tasks/{t1}"), None, None).await;
    let update_actors: Vec<&str> = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "task_updated")
        .map(|e| e["actor"].as_str().unwrap())
        .collect();
    assert_eq!(update_actors, [A, A]);
}

#[tokio::test]
async fn device_token_cannot_act_for_or_reregister_another_devices_agent() {
    let t = T::new();
    t.register(A, Some(super::REPO), Some("main")).await;
    t.board("factory", &[super::REPO]).await;

    // Mint a second non-user device token (`air`).
    let air = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": "air" })))
        .await
        .1;
    let air_bearer = format!("Bearer {}", air["token"].as_str().unwrap());
    let user_bearer = format!("Bearer {}", t.user_token);

    let as_air = |agent: Option<&'static str>| {
        let mut h = vec![("authorization", air_bearer.as_str())];
        if let Some(a) = agent {
            h.push(("x-board-agent", a));
        }
        h
    };
    let assert_refused_naming = |s: axum::http::StatusCode, v: &serde_json::Value, owner: &str| {
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (403, Some("forbidden")),
            "{v}"
        );
        let msg = v["message"].as_str().unwrap();
        let next = v["next"].as_str().unwrap();
        assert!(msg.contains(owner), "message should name {owner}: {v}");
        assert!(next.contains(owner), "next should name {owner}: {v}");
        assert!(
            next.contains("user token"),
            "next should mention moving with a user token: {v}"
        );
    };

    // 1. Standard body-carrying endpoint refused with 403 naming `mac`.
    let (s, v) = t
        .send(
            "POST",
            "/v1/tasks",
            &as_air(Some(A)),
            Some(json!({ "agent": A, "board": "factory", "title": "Spoofed" })),
        )
        .await;
    assert_refused_naming(s, &v, "mac");

    // 2. Header-only endpoints (`DELETE /v1/leases/{id}`, `POST /v1/feedback`,
    //    `GET /v1/tasks?mine=true`, `GET /v1/snapshot`) refuse another device's agent.
    let leased = t
        .ok(
            "POST",
            "/v1/leases",
            Some(A),
            Some(json!({ "agent": A, "repo": super::REPO, "globs": ["src/auth.rs"] })),
        )
        .await;
    let lease_id = leased["leases"][0]["id"].as_i64().unwrap();
    let (s, v) = t
        .send(
            "DELETE",
            &format!("/v1/leases/{lease_id}"),
            &as_air(Some(A)),
            None,
        )
        .await;
    assert_refused_naming(s, &v, "mac");

    let (s, v) = t
        .send(
            "POST",
            "/v1/feedback",
            &as_air(Some(A)),
            Some(json!({ "about": "board", "text": "Spoofed feedback" })),
        )
        .await;
    assert_refused_naming(s, &v, "mac");

    let (s, v) = t
        .send("GET", "/v1/tasks?mine=true", &as_air(Some(A)), None)
        .await;
    assert_refused_naming(s, &v, "mac");

    let (s, v) = t.send("GET", "/v1/snapshot", &as_air(Some(A)), None).await;
    assert_refused_naming(s, &v, "mac");

    let (s, v) = t
        .send(
            "POST",
            "/v1/boards",
            &as_air(Some(A)),
            Some(json!({ "slug": "spoof", "title": "Spoof" })),
        )
        .await;
    assert_refused_naming(s, &v, "mac");

    let (s, v) = t
        .send(
            "DELETE",
            "/v1/boards/factory/coordinator",
            &as_air(Some(A)),
            None,
        )
        .await;
    assert_refused_naming(s, &v, "mac");

    // Same device (`mac`) can still release its own lease and post feedback.
    let (s, _) = t
        .call("DELETE", &format!("/v1/leases/{lease_id}"), Some(A), None)
        .await;
    assert_eq!(s.as_u16(), 204);
    let (s, fb) = t
        .call(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({ "about": "board", "text": "Own device feedback" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{fb}");
    let fb_id = fb["task"]["id"].as_str().unwrap();
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/feedback/{fb_id}/resolve"),
            &as_air(Some(A)),
            Some(json!({ "kind": "dismissed", "reason": "spoof" })),
        )
        .await;
    assert_refused_naming(s, &v, "mac");

    // Refused cross-device attempts do not record api_errors under the victim agent.
    assert_eq!(t.count("SELECT COUNT(*) FROM api_errors"), 0);

    // 3. Device token cannot re-register another device's agent to steal it.
    let (s, v) = t
        .send(
            "POST",
            "/v1/agents",
            &as_air(Some(A)),
            Some(json!({ "id": A, "runtime": "claude", "device": "air" })),
        )
        .await;
    assert_refused_naming(s, &v, "mac");
    // Sending another header id to bypass the extractor is still refused by `act_as`.
    let (s, v) = t
        .send(
            "POST",
            "/v1/agents",
            &as_air(Some("t3:air-other")),
            Some(json!({ "id": A, "runtime": "claude", "device": "air" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    assert_eq!(
        t.ok("GET", &format!("/v1/agents/{A}"), None, None).await["device"],
        "mac"
    );

    // 4. Both a `--user` device token and a Tailscale browser session can act as `A`
    //    and move `A` between devices.
    let (s, v) = t
        .send(
            "GET",
            "/v1/tasks?mine=true",
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            None,
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (s, v) = t
        .send(
            "GET",
            "/v1/tasks?mine=true",
            &[("tailscale-user-login", USER), ("x-board-agent", A)],
            None,
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // Move `A` from `mac` to `air` with the `--user` token.
    let (s, moved) = t
        .send(
            "POST",
            "/v1/agents",
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "id": A, "runtime": "claude", "device": "air",
                "repo": super::REPO, "branch": "main",
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{moved}");
    assert_eq!(moved["device"], "air");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM events WHERE type = 'agent_registered'"),
        2,
        "moving an agent to another device emits agent_registered"
    );

    // Now `air` can act as `A`, and `mac` is refused with 403 naming `air`.
    let (s, v) = t
        .send("GET", "/v1/tasks?mine=true", &as_air(Some(A)), None)
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (s, v) = t.call("GET", "/v1/tasks?mine=true", Some(A), None).await;
    assert_refused_naming(s, &v, "air");

    // Tailscale browser user can move `A` back to `mac`.
    let (s, moved_back) = t
        .send(
            "POST",
            "/v1/agents",
            &[("tailscale-user-login", USER), ("x-board-agent", A)],
            Some(json!({ "id": A, "runtime": "claude", "device": "mac" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{moved_back}");
    assert_eq!(moved_back["device"], "mac");
    let (s, v) = t.call("GET", "/v1/tasks?mine=true", Some(A), None).await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // 5. An unregistered agent id can still register on any device, which then owns it.
    let fresh = "t3:fresh-on-air";
    let (s, registered) = t
        .send(
            "POST",
            "/v1/agents",
            &as_air(Some(fresh)),
            Some(json!({ "id": fresh, "runtime": "claude", "device": "air" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{registered}");
    assert_eq!(registered["device"], "air");
    let (s, v) = t
        .call("GET", "/v1/tasks?mine=true", Some(fresh), None)
        .await;
    assert_refused_naming(s, &v, "air");
}

#[tokio::test]
async fn only_user_can_create_approver_token_and_approver_is_scoped_to_approved_routes() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[super::REPO]).await;

    // 1. Regular device token cannot create an approver token.
    let (s, v) = t
        .call(
            "POST",
            "/v1/admin/devices",
            Some(A),
            Some(json!({ "name": "evil-approver", "approver": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );

    // 2. Full `--user` device token CAN create an approver token; Tailscale browser user too.
    let (s, created) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mac-approver", "approver": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{created}");
    let approver_token = created["token"].as_str().unwrap().to_owned();
    let approver_bearer = format!("Bearer {approver_token}");

    let (s, ts_created) = t
        .send(
            "POST",
            "/v1/admin/devices",
            &[("tailscale-user-login", USER)],
            Some(json!({ "name": "air-approver", "approver": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ts_created}");

    // `GET /v1/admin/devices` reports `approver: true, user: false` and `GET /v1/devices`
    // marks it control-plane so it never looks like an offline runner host.
    let admin_list = t.as_user("GET", "/v1/admin/devices", None).await.1;
    let entry = admin_list
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == "mac-approver")
        .expect("mac-approver listed");
    assert_eq!(
        (entry["user"].as_bool(), entry["approver"].as_bool()),
        (Some(false), Some(true))
    );
    let fleet_list = t.ok("GET", "/v1/devices", None, None).await;
    let fleet_entry = fleet_list
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == "mac-approver")
        .expect("mac-approver in /v1/devices");
    assert_eq!(fleet_entry["role"], "control");
    assert_eq!(fleet_entry["status_source"], "token_only");

    // 3. Approver token itself cannot create another approver (or regular) device token.
    let (s, v) = t
        .send(
            "POST",
            "/v1/admin/devices",
            &[("authorization", approver_bearer.as_str())],
            Some(json!({ "name": "nested-approver", "approver": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );

    // 4. Approver token is refused with 403 forbidden on EVERY `/v1` route except the 9
    //    approved-change routes (verified exhaustively against `CLIENT_ERROR_ROUTES` +
    //    `POST /v1/errors`, which `contract::client_error_routes_matches_v1_router_bidirectionally`
    //    keeps in 1:1 parity with `api::router`).
    const APPROVED_ROUTES: &[&str] = &[
        "POST /v1/boards/{slug}/approved",
        "POST /v1/usage/approved",
        "POST /v1/usage/{provider}/{account}/approved",
        "POST /v1/asks/{id}/approved",
        "POST /v1/tasks/{id}/approved-take",
        "POST /v1/tasks/{id}/approved-accept",
        "POST /v1/tasks/{id}/approved-expedite",
        "POST /v1/tasks/{id}/approved-drop",
        "POST /v1/admin/devices/{name}/approved-drain",
        "POST /v1/admin/devices/{name}/approved-update",
    ];
    let mut checked = 0usize;
    for &route in board_proto::CLIENT_ERROR_ROUTES
        .iter()
        .chain(std::iter::once(&"POST /v1/errors"))
    {
        if APPROVED_ROUTES.contains(&route) {
            continue;
        }
        let (method, template) = route.split_once(' ').expect("METHOD PATH");
        let path = template
            .replace("{slug}", "factory")
            .replace("{agent}", A)
            .replace("{provider}", "anthropic")
            .replace("{account}", "default")
            .replace("{name}", "mac")
            .replace("{host}", "mac")
            .replace("{job_key}", "job-1")
            .replace(
                "{id}",
                if template.starts_with("/v1/agents/") {
                    A
                } else if template.starts_with("/v1/tasks/")
                    || template.starts_with("/v1/feedback/")
                {
                    "factory-1"
                } else if template.starts_with("/v1/runs/") {
                    "run-1"
                } else {
                    "1"
                },
            );
        let body = matches!(method, "POST" | "PUT" | "PATCH").then(|| json!({}));
        let (s, v) = t
            .send(
                method,
                &path,
                &[
                    ("authorization", approver_bearer.as_str()),
                    ("x-board-agent", A),
                ],
                body,
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (403, Some("forbidden")),
            "approver token must be refused on {route} (called {method} {path}): got {s} {v}"
        );
        assert!(
            v["message"].as_str().unwrap_or("").contains("approver"),
            "expected approver-scope message on {route}: {v}"
        );
        checked += 1;
    }
    assert!(
        checked >= 60,
        "expected to check every non-approved /v1 route, got {checked}"
    );

    // 5. Approver token succeeds on ALL 8 approved-change routes for agent `A` (registered on
    //    `mac`, distinct from `mac-approver`) and records actor, approver device, and words.
    let approver_headers = [
        ("authorization", approver_bearer.as_str()),
        ("x-board-agent", A),
    ];

    // 5a. POST /v1/boards/{slug}/approved
    let (s, board) = t
        .send(
            "POST",
            "/v1/boards/factory/approved",
            &approver_headers,
            Some(json!({
                "said": "bump factory parallel to 2",
                "change": { "parallel_tasks": 2 }
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{board}");
    assert_eq!(board["parallel_tasks"], 2);

    // 5b. POST /v1/usage/approved
    let (s, reserve) = t
        .send(
            "POST",
            "/v1/usage/approved",
            &approver_headers,
            Some(json!({
                "said": "turn off legacy reserve",
                "reserve": null
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{reserve}");
    assert_eq!(reserve["reserve"], serde_json::Value::Null);

    // 5c. POST /v1/usage/{provider}/{account}/approved
    let (s, bucket) = t
        .send(
            "POST",
            "/v1/usage/antigravity/default/approved",
            &approver_headers,
            Some(json!({
                "said": "set antigravity reserve to 3",
                "reserve": 3.0
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{bucket}");
    assert_eq!(bucket["reserve"], 3.0);

    // 5d. POST /v1/asks/{id}/approved
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "board": "factory",
                "agent": A,
                "kind": "decision",
                "question": "Proceed?"
            })),
        )
        .await;
    let ask_id = ask["id"].as_i64().unwrap();
    let (s, answered) = t
        .send(
            "POST",
            &format!("/v1/asks/{ask_id}/approved"),
            &approver_headers,
            Some(json!({
                "said": "yes go ahead",
                "answer": "Proceed"
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{answered}");
    assert_eq!(answered["status"], "answered");

    // 5e. POST /v1/tasks/{id}/approved-accept
    let prop = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "factory",
                "agent": A,
                "title": "Proposal: scoped approver",
                "body": "Proposal: scoped approver",
                "auto": false
            })),
        )
        .await;
    let prop_id = prop["id"].as_str().unwrap().to_owned();
    let (s, accepted) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_id}/approved-accept"),
            &approver_headers,
            Some(json!({ "said": "accept that proposal" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{accepted}");
    assert_eq!(accepted["auto"], true);

    // 5f. POST /v1/tasks/{id}/approved-take
    let (s, taken) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_id}/approved-take"),
            &approver_headers,
            Some(json!({ "said": "take it now" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{taken}");
    assert_eq!(taken["status"], "doing");
    assert_eq!(taken["owner"], A);

    // 5g. POST /v1/tasks/{id}/approved-expedite
    let (s, expedited) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_id}/approved-expedite"),
            &approver_headers,
            Some(json!({ "said": "expedite that task", "expedited": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{expedited}");
    assert_eq!(expedited["expedited"], true);

    // 5h. POST /v1/admin/devices/{name}/approved-drain
    let (s, drained) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-drain",
            &approver_headers,
            Some(json!({ "said": "drain mac for maintenance", "drain": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{drained}");
    assert_eq!(drained["name"], "mac");
    assert_eq!(drained["drain"], true);

    // 5h-2. POST /v1/admin/devices/{name}/approved-update
    let (s, updated) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-update",
            &approver_headers,
            Some(json!({ "said": "set mac preference to 20", "preference": 20 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{updated}");
    assert_eq!(updated["name"], "mac");
    assert_eq!(updated["preference"], 20);

    // 5i. POST /v1/tasks/{id}/approved-drop (including origin=user tasks)
    let user_task = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "factory",
                "agent": A,
                "title": "User task to drop via approver",
                "origin": "user",
            })),
        )
        .await;
    let user_task_id = user_task["id"].as_str().unwrap().to_owned();
    let (s, dropped) = t
        .send(
            "POST",
            &format!("/v1/tasks/{user_task_id}/approved-drop"),
            &approver_headers,
            Some(json!({
                "said": "drop that user task",
                "reason": "moved elsewhere"
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{dropped}");
    assert_eq!(dropped["status"], "dropped");

    // Verify durable audit events record the agent, the approver device, and the quoted words.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=200", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let board_ev = events
        .iter()
        .find(|e| {
            e["type"] == "board_updated" && e["payload"]["said"] == "bump factory parallel to 2"
        })
        .expect("approved board_updated event");
    assert_eq!(board_ev["actor"], A);
    assert_eq!(board_ev["payload"]["approved"], "said");
    assert_eq!(board_ev["payload"]["device"], "mac-approver");
    let exp_ev = events
        .iter()
        .find(|e| e["type"] == "task_updated" && e["payload"]["said"] == "expedite that task")
        .expect("approved expedite task_updated event");
    assert_eq!(exp_ev["actor"], A);
    assert_eq!(exp_ev["payload"]["approved"], "said");
    assert_eq!(exp_ev["payload"]["device"], "mac-approver");
    assert_eq!(exp_ev["payload"]["expedited"], true);
    assert_eq!(exp_ev["payload"]["expedited_from"], false);
    let drain_ev = events
        .iter()
        .find(|e| {
            e["type"] == "device_updated" && e["payload"]["said"] == "drain mac for maintenance"
        })
        .expect("approved drain device_updated event");
    assert_eq!(drain_ev["actor"], A);
    assert_eq!(drain_ev["payload"]["device"], "mac");
    assert_eq!(drain_ev["payload"]["approver_device"], "mac-approver");
    assert_eq!(drain_ev["payload"]["approved"], "said");
    assert_eq!(drain_ev["payload"]["drain"], true);
    assert_eq!(drain_ev["payload"]["drain_from"], false);
    assert_eq!(drain_ev["payload"]["fields"], json!(["drain"]));
    let update_ev = events
        .iter()
        .find(|e| {
            e["type"] == "device_updated" && e["payload"]["said"] == "set mac preference to 20"
        })
        .expect("approved update device_updated event");
    assert_eq!(update_ev["actor"], A);
    assert_eq!(update_ev["payload"]["device"], "mac");
    assert_eq!(update_ev["payload"]["approver_device"], "mac-approver");
    assert_eq!(update_ev["payload"]["approved"], "said");
    assert_eq!(update_ev["payload"]["preference"], 20);
    assert_eq!(update_ev["payload"]["preference_from"], 0);
    assert_eq!(update_ev["payload"]["fields"], json!(["preference"]));
    let drop_ev = events
        .iter()
        .find(|e| e["type"] == "task_updated" && e["payload"]["said"] == "drop that user task")
        .expect("approved drop task_updated event");
    assert_eq!(drop_ev["actor"], A);
    assert_eq!(drop_ev["payload"]["approved"], "said");
    assert_eq!(drop_ev["payload"]["device"], "mac-approver");
    assert_eq!(drop_ev["payload"]["to"], "dropped");
    assert_eq!(drop_ev["payload"]["reason"], "moved elsewhere");

    // 6. Approver token cannot impersonate another device's `dispatch:<other>` agent.
    let (s, v) = t
        .send(
            "POST",
            "/v1/boards/factory/approved",
            &[
                ("authorization", approver_bearer.as_str()),
                ("x-board-agent", "dispatch:mac"),
            ],
            Some(json!({
                "said": "spoof",
                "change": { "parallel_tasks": 3 }
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );

    // 7. Revoking an approver token stops it immediately, and reusing the name as a regular
    //    device resets `approver` to false and `role` to runner.
    let (s, _) = t
        .as_user("DELETE", "/v1/admin/devices/mac-approver", None)
        .await;
    assert_eq!(s.as_u16(), 204);
    let (s, v) = t
        .send(
            "POST",
            "/v1/boards/factory/approved",
            &approver_headers,
            Some(json!({
                "said": "after revoke",
                "change": { "parallel_tasks": 3 }
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (401, Some("unauthorized"))
    );

    let reused = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mac-approver" })),
        )
        .await
        .1;
    let reused_bearer = format!("Bearer {}", reused["token"].as_str().unwrap());
    let (s, _) = t
        .send(
            "GET",
            "/v1/boards",
            &[("authorization", reused_bearer.as_str())],
            None,
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, v) = t
        .send(
            "POST",
            "/v1/boards/factory/approved",
            &[
                ("authorization", reused_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "no longer approver",
                "change": { "parallel_tasks": 3 }
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
}

#[tokio::test]
async fn existing_user_device_tokens_remain_backward_compatible_on_approved_and_user_routes() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[super::REPO]).await;
    let user_bearer = format!("Bearer {}", t.user_token);
    let user_with_agent = [
        ("authorization", user_bearer.as_str()),
        ("x-board-agent", A),
    ];

    // Full `--user` device token (`phone`) still passes approved-change routes.
    let (s, board) = t
        .send(
            "POST",
            "/v1/boards/factory/approved",
            &user_with_agent,
            Some(json!({
                "said": "allow 2 parallel",
                "change": { "parallel_tasks": 2 }
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{board}");
    assert_eq!(board["parallel_tasks"], 2);

    let (s, reserve) = t
        .send(
            "POST",
            "/v1/usage/approved",
            &user_with_agent,
            Some(json!({ "said": "reserve 4", "reserve": 4.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{reserve}");
    assert_eq!(reserve["reserve"], 4.0);

    // And still passes every user-only route (admin devices, ask answer, board delete).
    let (s, devices) = t.as_user("GET", "/v1/admin/devices", None).await;
    assert_eq!(s.as_u16(), 200, "{devices}");
    let phone = devices
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == "phone")
        .expect("phone listed");
    assert_eq!(
        (phone["user"].as_bool(), phone["approver"].as_bool()),
        (Some(true), Some(false))
    );

    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "board": "factory",
                "agent": A,
                "kind": "decision",
                "question": "Ship?"
            })),
        )
        .await;
    let ask_id = ask["id"].as_i64().unwrap();
    let (s, answered) = t
        .as_user(
            "POST",
            &format!("/v1/asks/{ask_id}/answer"),
            Some(json!({ "answer": "yes" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{answered}");

    let (s, closed) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "status": "closed" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{closed}");
    let (s, v) = t.as_user("DELETE", "/v1/boards/factory", None).await;
    assert_eq!(s.as_u16(), 204, "{v}");
}

#[tokio::test]
async fn surface_task_attributes_non_user_device_callers_and_enforces_cross_device_scope() {
    let t = T::new();
    t.board("factory", &[super::REPO]).await;
    t.set_parallel_tasks("factory", 5).await;
    t.register("acp:mac-worker-1", None, None).await;
    t.register("acp:mac-worker-2", None, None).await;
    t.register("acp:mac-worker-3", None, None).await;
    t.register("t3:mac-live-owner", None, None).await;
    t.register("dispatch:mac", None, None).await;

    // Create a second non-user device `air`.
    let (s, created_air) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "air", "user": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{created_air}");
    let air_token = created_air["token"].as_str().unwrap().to_owned();
    let mac_bearer = format!("Bearer {}", t.token);
    let air_bearer = format!("Bearer {air_token}");
    let user_bearer = format!("Bearer {}", t.user_token);

    // Heartbeat both devices with device-rpc-v1 so explicit and implicit device selection work.
    for (dev, bearer) in [("mac", mac_bearer.as_str()), ("air", air_bearer.as_str())] {
        let (s, hb) = t
            .send(
                "PUT",
                &format!("/v1/devices/{dev}/heartbeat"),
                &[("authorization", bearer)],
                Some(json!({
                    "protocol_features": ["v1-json", "device-rpc-v1"],
                    "repos": [super::REPO],
                })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{hb}");
    }

    // Helper: create a task + active managed worker run on `mac`.
    let make_task_with_mac_run = |title: &'static str, worker: &'static str| {
        let t = &t;
        async move {
            let task = t
                .ok(
                    "POST",
                    "/v1/tasks",
                    Some(worker),
                    Some(json!({
                        "board": "factory",
                        "title": title,
                        "agent": worker,
                        "auto": true,
                    })),
                )
                .await;
            let tid = task["id"].as_str().unwrap().to_owned();
            let run = t
                .ok(
                    "POST",
                    "/v1/runs",
                    Some("dispatch:mac"),
                    Some(json!({
                        "kind": "worker",
                        "origin": "managed",
                        "device": "mac",
                        "runner": "acp",
                        "board": "factory",
                        "task_id": tid,
                        "agent_id": worker,
                        "state": "running",
                    })),
                )
                .await;
            let run_id = run["id"].as_str().unwrap().to_owned();
            (tid, run_id)
        }
    };

    // Helper: answer one `task.surface` RPC on `dev` with a fresh session id.
    let answer_surface_rpc = |dev: &'static str, bearer: String, session_id: &'static str| {
        let t = &t;
        async move {
            let (s, polled) = t
                .send(
                    "GET",
                    &format!("/v1/devices/{dev}/rpc/poll?wait_secs=5"),
                    &[("authorization", bearer.as_str())],
                    None,
                )
                .await;
            assert_eq!(s.as_u16(), 200, "{polled}");
            let calls = polled.as_array().unwrap();
            assert_eq!(calls.len(), 1, "{polled}");
            assert_eq!(calls[0]["method"], "task.surface");
            let call_id = calls[0]["id"].as_str().unwrap();
            let (s, v) = t
                .send(
                    "POST",
                    &format!("/v1/devices/{dev}/rpc/{call_id}/reply"),
                    &[("authorization", bearer.as_str())],
                    Some(json!({
                        "ok": true,
                        "result": {
                            "host_kind": "orca",
                            "native_id_key": "session_id",
                            "session_id": session_id,
                            "agent_id": format!("orca:{session_id}"),
                            "runtime": "antigravity",
                        }
                    })),
                )
                .await;
            assert_eq!(s.as_u16(), 204, "{v}");
        }
    };

    // Helper: assert audit actor across sticky_wakes, runs.reason, run_cancelled, task_taken, and Trail Rule note.
    let assert_surface_actor = |task_id: &str, run_id: &str, expected_actor: &str| {
        let one = |sql: String| {
            t.strings(&sql)
                .into_iter()
                .next()
                .unwrap_or_else(|| panic!("expected row for SQL: {sql}"))
        };
        let wake_payload = one(format!(
            "SELECT payload_json FROM sticky_wakes WHERE run_id = '{run_id}' AND kind = 'cancel'"
        ));
        let wake_json: serde_json::Value = serde_json::from_str(&wake_payload).unwrap();
        assert_eq!(
            wake_json["actor"].as_str(),
            Some(expected_actor),
            "sticky_wakes actor mismatch: {wake_json}"
        );
        assert!(
            wake_json["reason"]
                .as_str()
                .unwrap()
                .contains(&format!("by {expected_actor}")),
            "sticky_wakes reason mismatch: {wake_json}"
        );

        let run_reason = one(format!("SELECT reason FROM runs WHERE id = '{run_id}'"));
        assert!(
            run_reason.contains(&format!("by {expected_actor}")),
            "runs.reason mismatch: {run_reason}"
        );

        let cancel_actor = one(format!(
            "SELECT actor FROM events WHERE type = 'run_cancelled' AND task = '{task_id}'"
        ));
        assert_eq!(
            cancel_actor, expected_actor,
            "run_cancelled event actor mismatch"
        );
        let cancel_payload = one(format!(
            "SELECT payload FROM events WHERE type = 'run_cancelled' AND task = '{task_id}'"
        ));
        let cancel_json: serde_json::Value = serde_json::from_str(&cancel_payload).unwrap();
        assert!(
            cancel_json["reason"]
                .as_str()
                .unwrap()
                .contains(&format!("by {expected_actor}")),
            "run_cancelled payload reason mismatch: {cancel_json}"
        );

        let taken_payload = one(format!(
            "SELECT payload FROM events WHERE type = 'task_taken' AND task = '{task_id}'"
        ));
        let taken_json: serde_json::Value = serde_json::from_str(&taken_payload).unwrap();
        assert_eq!(
            taken_json["actor"].as_str(),
            Some(expected_actor),
            "task_taken payload actor mismatch: {taken_json}"
        );

        let note_text = one(format!(
            "SELECT text FROM notes WHERE task = '{task_id}' ORDER BY id DESC LIMIT 1"
        ));
        assert!(
            note_text.contains(&format!("by {expected_actor}")),
            "Trail Rule note must name actor {expected_actor}: {note_text}"
        );
        if expected_actor != "user" {
            assert!(
                !note_text.contains("by user"),
                "non-user surface must never spoof 'by user' in Trail Rule note: {note_text}"
            );
            assert!(
                !wake_json["reason"].as_str().unwrap().contains("by user"),
                "non-user surface must never spoof 'by user' in sticky_wakes: {wake_json}"
            );
        }
    };

    // 1. Non-user device token (`mac`) omitting X-Board-Agent targeting itself attributes to
    //    `device:mac` (never `"user"`) in sticky_wakes, run_cancelled, task_taken, and Trail Rule note.
    let (tid_device, run_device) =
        make_task_with_mac_run("Self surface via CLI", "acp:mac-worker-1").await;
    let ((), (s, resp)) = tokio::join!(
        answer_surface_rpc("mac", mac_bearer.clone(), "sess-device-1"),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            t.send(
                "POST",
                &format!("/v1/tasks/{tid_device}/surface"),
                &[("authorization", mac_bearer.as_str())],
                Some(json!({ "device": "mac" })),
            )
            .await
        }
    );
    assert_eq!(s.as_u16(), 200, "{resp}");
    assert_surface_actor(&tid_device, &run_device, "device:mac");

    // 2. Daemon auto-surface (`mac` with X-Board-Agent: dispatch:mac) attributes to `dispatch:mac`.
    let (tid_dispatch, run_dispatch) =
        make_task_with_mac_run("Daemon auto-surface", "acp:mac-worker-2").await;
    let ((), (s, resp)) = tokio::join!(
        answer_surface_rpc("mac", mac_bearer.clone(), "sess-dispatch-2"),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            t.send(
                "POST",
                &format!("/v1/tasks/{tid_dispatch}/surface"),
                &[
                    ("authorization", mac_bearer.as_str()),
                    ("x-board-agent", "dispatch:mac"),
                ],
                Some(json!({ "device": "mac" })),
            )
            .await
        }
    );
    assert_eq!(s.as_u16(), 200, "{resp}");
    assert_surface_actor(&tid_dispatch, &run_dispatch, "dispatch:mac");

    // 3. Auth boundary checks: non-user device token omitting device, naming another device, or
    //    sending a worker X-Board-Agent is refused with 403 forbidden.
    let (tid_cross_run, run_cross) =
        make_task_with_mac_run("Active run on mac", "acp:mac-worker-3").await;
    for (headers, body) in [
        (vec![("authorization", mac_bearer.as_str())], json!({})),
        (
            vec![("authorization", mac_bearer.as_str())],
            json!({ "device": "air" }),
        ),
        (
            vec![
                ("authorization", mac_bearer.as_str()),
                ("x-board-agent", "acp:mac-worker-3"),
            ],
            json!({ "device": "mac" }),
        ),
    ] {
        let (s, v) = t
            .send(
                "POST",
                &format!("/v1/tasks/{tid_cross_run}/surface"),
                &headers,
                Some(body),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (403, Some("forbidden")),
            "{v}"
        );
    }

    // 4. Cross-device scoping: `air` non-user token (with or without `dispatch:air`) CANNOT
    //    surface a task that has an active managed run on `mac`.
    for headers in [
        vec![("authorization", air_bearer.as_str())],
        vec![
            ("authorization", air_bearer.as_str()),
            ("x-board-agent", "dispatch:air"),
        ],
    ] {
        let (s, v) = t
            .send(
                "POST",
                &format!("/v1/tasks/{tid_cross_run}/surface"),
                &headers,
                Some(json!({ "device": "air" })),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (403, Some("forbidden")),
            "air must not cancel mac's active managed run: {v}"
        );
        assert!(
            v["message"]
                .as_str()
                .unwrap()
                .contains("belongs to device mac"),
            "{v}"
        );
    }
    // Zero RPCs dispatched to `air`, and `mac`'s run still has zero cancel sticky_wakes.
    let (s, pending_air) = t
        .send(
            "GET",
            "/v1/devices/air/rpc/poll?wait_secs=0",
            &[("authorization", air_bearer.as_str())],
            None,
        )
        .await;
    assert_eq!((s.as_u16(), pending_air), (200, json!([])));
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM sticky_wakes WHERE run_id = '{run_cross}'"
        )),
        0
    );

    // 5. Cross-device scoping: `air` non-user token CANNOT hijack a live `doing` task owned by a
    //    non-ended agent on `mac` when there is no open ask.
    let live_task = t
        .ok(
            "POST",
            "/v1/tasks",
            Some("t3:mac-live-owner"),
            Some(json!({
                "board": "factory",
                "title": "Live interactive task on mac",
                "agent": "t3:mac-live-owner",
                "claim": true,
            })),
        )
        .await;
    assert_eq!(live_task["status"], "doing", "{live_task}");
    assert_eq!(live_task["owner"], "t3:mac-live-owner", "{live_task}");
    let tid_live = live_task["id"].as_str().unwrap().to_owned();
    for headers in [
        vec![("authorization", air_bearer.as_str())],
        vec![
            ("authorization", air_bearer.as_str()),
            ("x-board-agent", "dispatch:air"),
        ],
    ] {
        let (s, v) = t
            .send(
                "POST",
                &format!("/v1/tasks/{tid_live}/surface"),
                &headers,
                Some(json!({ "device": "air" })),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (403, Some("forbidden")),
            "air must not hijack mac's live doing task: {v}"
        );
        assert!(
            v["message"].as_str().unwrap().contains("on device mac"),
            "{v}"
        );
    }

    // 6. TOCTOU guard in `commit_surface`: if a managed run starts on `mac` while `air`'s RPC is
    //    in flight, `commit_surface` refuses `air`'s non-user commit with 403 and leaves `mac`'s
    //    run untouched.
    let toctou_task = t
        .ok(
            "POST",
            "/v1/tasks",
            Some("acp:mac-worker-3"),
            Some(json!({
                "board": "factory",
                "title": "TOCTOU cross-device run",
                "agent": "acp:mac-worker-3",
                "auto": true,
            })),
        )
        .await;
    let tid_toctou = toctou_task["id"].as_str().unwrap().to_owned();
    let (toctou_run_id, (s_toctou, v_toctou)) = tokio::join!(
        async {
            let (s, polled) = t
                .send(
                    "GET",
                    "/v1/devices/air/rpc/poll?wait_secs=5",
                    &[("authorization", air_bearer.as_str())],
                    None,
                )
                .await;
            assert_eq!(s.as_u16(), 200, "{polled}");
            let call_id = polled[0]["id"].as_str().unwrap().to_owned();
            // Start a managed run on `mac` while `air`'s task.surface RPC is in flight.
            let run = t
                .ok(
                    "POST",
                    "/v1/runs",
                    Some("dispatch:mac"),
                    Some(json!({
                        "kind": "worker",
                        "origin": "managed",
                        "device": "mac",
                        "runner": "acp",
                        "board": "factory",
                        "task_id": tid_toctou,
                        "agent_id": "acp:mac-worker-3",
                        "state": "running",
                    })),
                )
                .await;
            let run_id = run["id"].as_str().unwrap().to_owned();
            let (s, _) = t
                .send(
                    "POST",
                    &format!("/v1/devices/air/rpc/{call_id}/reply"),
                    &[("authorization", air_bearer.as_str())],
                    Some(json!({
                        "ok": true,
                        "result": {
                            "host_kind": "orca",
                            "native_id_key": "session_id",
                            "session_id": "sess-toctou-air",
                            "agent_id": "orca:sess-toctou-air",
                            "runtime": "antigravity",
                        }
                    })),
                )
                .await;
            assert_eq!(s.as_u16(), 204);
            run_id
        },
        async {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            t.send(
                "POST",
                &format!("/v1/tasks/{tid_toctou}/surface"),
                &[("authorization", air_bearer.as_str())],
                Some(json!({ "device": "air" })),
            )
            .await
        }
    );
    assert_eq!(
        (s_toctou.as_u16(), v_toctou["code"].as_str()),
        (403, Some("forbidden")),
        "commit_surface must refuse cross-device run cancellation on TOCTOU race: {v_toctou}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM sticky_wakes WHERE run_id = '{toctou_run_id}'"
        )),
        0
    );

    // 7. User-token surfacing (`--user` token `phone`) CAN surface cross-device and attributes to
    //    `"user"` across sticky_wakes, run_cancelled, task_taken, and Trail Rule note.
    let ((), (s, resp)) = tokio::join!(
        answer_surface_rpc("air", air_bearer.clone(), "sess-user-3"),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            t.send(
                "POST",
                &format!("/v1/tasks/{tid_cross_run}/surface"),
                &[("authorization", user_bearer.as_str())],
                Some(json!({ "device": "air" })),
            )
            .await
        }
    );
    assert_eq!(s.as_u16(), 200, "{resp}");
    assert_surface_actor(&tid_cross_run, &run_cross, "user");

    // 8. Cross-device daemon auto-surface (`dispatch:air`) still succeeds for a `blocked` task
    //    with an open ask created by a `mac` worker when no foreign managed run is active, and
    //    attributes the handoff to `dispatch:air` (never `"user"`).
    let ask_task = t
        .ok(
            "POST",
            "/v1/tasks",
            Some("acp:mac-worker-1"),
            Some(json!({
                "board": "factory",
                "title": "Blocked on design ask from mac",
                "agent": "acp:mac-worker-1",
                "auto": true,
            })),
        )
        .await;
    let tid_ask = ask_task["id"].as_str().unwrap().to_owned();
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some("acp:mac-worker-1"),
            Some(json!({
                "board": "factory",
                "task": tid_ask,
                "agent": "acp:mac-worker-1",
                "kind": "decision",
                "question": "Pick layout?\nReason: design",
                "options": ["A", "B"],
            })),
        )
        .await;
    let ask_id = ask["id"].as_i64().unwrap();
    let ((), (s, resp)) = tokio::join!(
        answer_surface_rpc("air", air_bearer.clone(), "sess-ask-air"),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            t.send(
                "POST",
                &format!("/v1/tasks/{tid_ask}/surface"),
                &[
                    ("authorization", air_bearer.as_str()),
                    ("x-board-agent", "dispatch:air"),
                ],
                Some(json!({ "device": "air", "ask_id": ask_id })),
            )
            .await
        }
    );
    assert_eq!(s.as_u16(), 200, "{resp}");
    let taken_payload = t
        .strings(&format!(
            "SELECT payload FROM events WHERE type = 'task_taken' AND task = '{tid_ask}'"
        ))
        .into_iter()
        .next()
        .unwrap();
    let taken_json: serde_json::Value = serde_json::from_str(&taken_payload).unwrap();
    assert_eq!(taken_json["actor"].as_str(), Some("dispatch:air"));
    let note_text = t
        .strings(&format!(
            "SELECT text FROM notes WHERE task = '{tid_ask}' ORDER BY id DESC LIMIT 1"
        ))
        .into_iter()
        .next()
        .unwrap();
    assert!(note_text.contains("by dispatch:air"), "{note_text}");
    assert!(!note_text.contains("by user"), "{note_text}");
}

#[tokio::test]
async fn non_user_device_tokens_never_record_user_actor_on_board_usage_and_coordinator_routes() {
    let t = T::new();
    let latest_event_actor = |event_type: &str| {
        t.strings(&format!(
            "SELECT actor FROM events WHERE type = '{event_type}' ORDER BY seq DESC LIMIT 1"
        ))
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("expected event of type {event_type}"))
    };

    // 1. create_board: non-user device token omitting X-Board-Agent -> device:mac;
    //    with X-Board-Agent -> that agent; user token & Tailscale user -> "user".
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(
            json!({ "slug": "dev-board", "title": "Device board", "repos": [], "autopilot": true }),
        ),
    )
    .await;
    assert_eq!(latest_event_actor("board_created"), "device:mac");

    t.ok(
        "POST",
        "/v1/boards",
        Some(A),
        Some(json!({ "slug": "agent-board", "title": "Agent board", "repos": [] })),
    )
    .await;
    assert_eq!(latest_event_actor("board_created"), A);

    let (s, v) = t
        .as_user(
            "POST",
            "/v1/boards",
            Some(json!({ "slug": "user-token-board", "title": "User token board", "repos": [] })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(latest_event_actor("board_created"), "user");

    let (s, v) = t
        .send(
            "POST",
            "/v1/boards",
            &[("tailscale-user-login", USER)],
            Some(json!({ "slug": "ts-user-board", "title": "Tailscale user board", "repos": [] })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(latest_event_actor("board_created"), "user");

    // 2. update_board: non-user device token -> device:mac; user callers -> "user".
    t.ok(
        "PATCH",
        "/v1/boards/dev-board",
        None,
        Some(json!({ "title": "Updated by device" })),
    )
    .await;
    assert_eq!(latest_event_actor("board_updated"), "device:mac");

    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/dev-board",
            Some(json!({ "title": "Updated by user token" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(latest_event_actor("board_updated"), "user");

    let (s, v) = t
        .send(
            "PATCH",
            "/v1/boards/dev-board",
            &[("tailscale-user-login", USER)],
            Some(json!({ "title": "Updated by Tailscale user" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(latest_event_actor("board_updated"), "user");

    // 3. claim_coordinator & release_coordinator: non-user device token -> device:mac;
    //    user token -> "user".
    t.ok(
        "POST",
        "/v1/boards/dev-board/coordinator",
        None,
        Some(json!({ "device": "mac" })),
    )
    .await;
    assert_eq!(latest_event_actor("board_updated"), "device:mac");

    t.ok("DELETE", "/v1/boards/dev-board/coordinator", None, None)
        .await;
    assert_eq!(latest_event_actor("board_updated"), "device:mac");

    let (s, v) = t
        .as_user(
            "POST",
            "/v1/boards/dev-board/coordinator",
            Some(json!({ "device": "mac" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(latest_event_actor("board_updated"), "user");

    let (s, v) = t
        .as_user("DELETE", "/v1/boards/dev-board/coordinator", None)
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(latest_event_actor("board_updated"), "user");

    // 4. end_judge: non-user device token omitting X-Board-Agent is refused as device:mac
    //    (never "user"); user token omitting X-Board-Agent records "user".
    t.register("dispatch:mac", None, None).await;
    t.register("acp:judge-1", None, None).await;
    t.ok(
        "POST",
        "/v1/boards/dev-board/coordinator",
        Some("dispatch:mac"),
        Some(json!({ "device": "mac", "agent": "dispatch:mac" })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/dev-board/judges",
        Some("dispatch:mac"),
        Some(json!({ "agent": "acp:judge-1", "kind": "verdict" })),
    )
    .await;
    let (status, code, v) = t
        .fail(
            "DELETE",
            "/v1/boards/dev-board/judges/acp:judge-1",
            None,
            None,
        )
        .await;
    assert_eq!((status, code.as_str()), (403, "forbidden"), "{v}");
    let msg = v["message"].as_str().unwrap();
    assert!(
        msg.starts_with("device:mac "),
        "expected device:mac actor in refusal: {msg}"
    );
    assert!(
        !msg.starts_with("user "),
        "must not attribute non-user refusal to user: {msg}"
    );

    let (s, v) = t
        .as_user("DELETE", "/v1/boards/dev-board/judges/acp:judge-1", None)
        .await;
    assert_eq!(s.as_u16(), 204, "{v}");
    let ended_payload = t
        .strings(
            "SELECT payload FROM events WHERE type = 'board_updated' ORDER BY seq DESC LIMIT 1",
        )
        .into_iter()
        .next()
        .unwrap();
    let ended_json: serde_json::Value = serde_json::from_str(&ended_payload).unwrap();
    assert_eq!(ended_json["ended"], json!(true), "{ended_json}");
    assert_eq!(ended_json["judge"], json!("acp:judge-1"), "{ended_json}");
    assert_eq!(latest_event_actor("board_updated"), "user");

    // 5. set_reserve (/v1/usage/reserve): non-user device token -> device:mac;
    //    user token & Tailscale user -> "user".
    t.ok(
        "PUT",
        "/v1/usage/reserve",
        None,
        Some(json!({ "reserve": 20 })),
    )
    .await;
    assert_eq!(latest_event_actor("usage_reserve_updated"), "device:mac");

    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 10 })))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(latest_event_actor("usage_reserve_updated"), "user");

    let (s, v) = t
        .send(
            "PUT",
            "/v1/usage/reserve",
            &[("tailscale-user-login", USER)],
            Some(json!({ "reserve": null })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(latest_event_actor("usage_reserve_updated"), "user");

    // 6. put_usage_bucket_reserve (/v1/usage/{provider}/{account}/reserve):
    //    non-user device token -> device:mac; user token -> "user".
    t.ok(
        "PUT",
        "/v1/usage/openai/personal/reserve",
        None,
        Some(json!({ "reserve": 25 })),
    )
    .await;
    assert_eq!(latest_event_actor("usage_reserve_updated"), "device:mac");

    let (s, v) = t
        .as_user(
            "PUT",
            "/v1/usage/openai/personal/reserve",
            Some(json!({ "reserve": 15 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(latest_event_actor("usage_reserve_updated"), "user");
}

#[tokio::test]
async fn delete_usage_bucket_rejects_device_and_approver_tokens_with_403_user_hint() {
    let t = T::new();
    let now = super::start();
    let read_at = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let reset =
        (now + chrono::TimeDelta::days(4)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    t.ok(
        "PUT",
        "/v1/usage/anthropic/default",
        None,
        Some(json!({
            "seven_day": { "percent": 33.0, "resets_at": reset },
            "read_at": read_at,
        })),
    )
    .await;

    // Create a scoped approver device token.
    let (s, created) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mac-approver", "approver": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{created}");
    let approver_bearer = format!("Bearer {}", created["token"].as_str().unwrap());

    // Regular device token is refused with 403 forbidden and an actionable `--user` hint.
    let (status, code, v) = t
        .fail("DELETE", "/v1/usage/anthropic/default", None, None)
        .await;
    assert_eq!((status, code.as_str()), (403, "forbidden"), "{v}");
    assert!(
        v["next"].as_str().is_some_and(|n| n.contains("--user")),
        "expected --user hint for device token refusal: {v}"
    );

    // Scoped approver token is refused with 403 forbidden and an actionable `--user` hint.
    let (s, v) = t
        .send(
            "DELETE",
            "/v1/usage/anthropic/default",
            &[("authorization", approver_bearer.as_str())],
            None,
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(
        v["next"].as_str().is_some_and(|n| n.contains("--user")),
        "expected --user hint for approver token refusal: {v}"
    );

    // Neither refused call deleted any rows or emitted `usage_bucket_deleted`.
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM usage_buckets \
             WHERE provider = 'anthropic' AND account = 'default'"
        ),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM events WHERE type = 'usage_bucket_deleted'"),
        0
    );

    // User token succeeds and records `actor = "user"`.
    let (s, v) = t
        .as_user("DELETE", "/v1/usage/anthropic/default", None)
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["provider"], "anthropic");
    assert_eq!(v["account"], "default");
    assert_eq!(v["deleted_anchors"], 1);
    assert_eq!(v["deleted_samples"], 1);
    let actor = t
        .strings(
            "SELECT actor FROM events WHERE type = 'usage_bucket_deleted' ORDER BY seq DESC LIMIT 1",
        )
        .into_iter()
        .next()
        .unwrap();
    assert_eq!(actor, "user");
}
