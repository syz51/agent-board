//! Server-side wire, routing, error, and config contract tests mechanized from contributor rules.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use axum::response::IntoResponse;
use serde_json::json;

use super::{REPO, T};
use crate::ServerConfig;
use crate::error::{
    Error, bad_transition, conflict, forbidden, invalid, not_found, refused, unauthorized,
};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

/// Extracts all `METHOD /v1/...` registrations from `crates/board-server/src/api.rs`'s `router()`
/// so `board_proto::CLIENT_ERROR_ROUTES` cannot silently drift behind newly added endpoints.
fn extract_v1_routes_from_api_rs(src: &str) -> BTreeSet<String> {
    let start = src
        .find("pub(crate) fn router(")
        .expect("router() in api.rs");
    let end = src[start..]
        .find(".fallback(unknown_api)")
        .expect(".fallback(unknown_api) in router()");
    let body = &src[start..start + end];

    let mut routes = BTreeSet::new();
    let mut rest = body;
    while let Some(idx) = rest.find(".route(") {
        rest = &rest[idx + ".route(".len()..];
        let mut depth = 1usize;
        let mut in_str = false;
        let mut escaped = false;
        let mut end_idx = None;
        for (i, ch) in rest.char_indices() {
            if in_str {
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    in_str = false;
                }
                continue;
            }
            match ch {
                '"' => in_str = true,
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end_idx = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let call = &rest[..end_idx.expect("balanced .route(...)")];
        let q1 = call.find('"').expect("route path opening quote");
        let q2 = call[q1 + 1..].find('"').expect("route path closing quote") + q1 + 1;
        let path = &call[q1 + 1..q2];
        let handlers = &call[q2 + 1..];
        for (method, pat) in [
            ("GET", "get("),
            ("POST", "post("),
            ("PUT", "put("),
            ("PATCH", "patch("),
            ("DELETE", "delete("),
        ] {
            if handlers.contains(pat) {
                let full = format!("{method} /v1{path}");
                if full != "POST /v1/errors" {
                    routes.insert(full);
                }
            }
        }
    }
    routes
}

#[test]
fn client_error_routes_matches_v1_router_bidirectionally() {
    let api_rs = fs::read_to_string(repo_root().join("crates/board-server/src/api.rs"))
        .expect("read api.rs");
    let mounted = extract_v1_routes_from_api_rs(&api_rs);
    let listed: BTreeSet<String> = board_proto::CLIENT_ERROR_ROUTES
        .iter()
        .map(|s| (*s).to_owned())
        .collect();

    assert_eq!(
        listed.len(),
        board_proto::CLIENT_ERROR_ROUTES.len(),
        "CLIENT_ERROR_ROUTES contains duplicate entries"
    );

    let missing_from_list: Vec<_> = mounted.difference(&listed).cloned().collect();
    let extra_in_list: Vec<_> = listed.difference(&mounted).cloned().collect();
    assert!(
        missing_from_list.is_empty() && extra_in_list.is_empty(),
        "CLIENT_ERROR_ROUTES drifted from api::router():\n  missing from CLIENT_ERROR_ROUTES: {missing_from_list:?}\n  extra in CLIENT_ERROR_ROUTES: {extra_in_list:?}"
    );
}

#[test]
fn deploy_server_example_toml_parses_cleanly() {
    let raw = fs::read_to_string(repo_root().join("deploy/server.example.toml"))
        .expect("read deploy/server.example.toml");
    let cfg = ServerConfig::from_toml(&raw).expect("deploy/server.example.toml must parse");
    assert_eq!(cfg.listen.ip().to_string(), "127.0.0.1");
    assert!(cfg.trust_identity_header);
}

#[tokio::test]
async fn every_error_helper_and_internal_error_emits_non_empty_next() {
    let cases = [
        invalid("bad field", "send a valid field"),
        not_found("missing", "check the id"),
        forbidden("not allowed", "use a user token"),
        unauthorized("missing token", "set Authorization header"),
        conflict("stale version", "re-read and retry"),
        refused("already claimed", "pick another task"),
        bad_transition("cannot close", "move to review first"),
        Error::Internal("boom".into()),
    ];
    for err in cases {
        let resp = err.into_response();
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 64)
            .await
            .expect("read error body");
        let parsed: board_proto::ApiError =
            serde_json::from_slice(&body).expect("parse ApiError json");
        let next = parsed.next.as_deref().unwrap_or("").trim();
        assert!(
            !next.is_empty(),
            "ApiError for {:?} must carry a non-empty `next` hint",
            parsed.code
        );
    }
}

#[tokio::test]
async fn open_enum_unknown_values_are_rejected_on_write_endpoints() {
    let t = T::new();
    let agent = "t3:contract-a";
    t.register(agent, None, None).await;
    t.board("demo", &[REPO]).await;

    let assert_rejected = |label: &str, status: axum::http::StatusCode, v: &serde_json::Value| {
        assert_eq!(
            status.as_u16(),
            400,
            "{label}: expected 400 invalid, got {status} ({v})"
        );
        assert_eq!(v["code"], "invalid", "{label}: expected code=invalid ({v})");
        let next = v["next"].as_str().unwrap_or("").trim();
        assert!(!next.is_empty(), "{label}: error must include `next` ({v})");
    };

    // PATCH /v1/boards/{slug} with unknown BoardKind
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/demo",
            Some(json!({ "kind": "future_kind" })),
        )
        .await;
    assert_rejected("PATCH /v1/boards/demo kind", s, &v);

    // POST /v1/tasks with unknown TaskOrigin, TaskSize, ResourceWeight
    for (field, val) in [
        ("origin", "future_origin"),
        ("size", "future_size"),
        ("weight", "future_weight"),
    ] {
        let mut payload = json!({ "board": "demo", "agent": agent, "title": "Bad enum" });
        payload[field] = json!(val);
        let (s, v) = t
            .call("POST", "/v1/tasks", Some(agent), Some(payload))
            .await;
        assert_rejected(&format!("POST /v1/tasks {field}"), s, &v);
    }

    // PATCH /v1/admin/devices/{name} with unknown role and unknown taint effect
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mac",
            Some(json!({ "role": "future_role" })),
        )
        .await;
    assert_rejected("PATCH /v1/admin/devices/mac role", s, &v);

    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mac",
            Some(json!({ "taints": [{ "key": "role", "value": "x", "effect": "future_effect" }] })),
        )
        .await;
    assert_rejected("PATCH /v1/admin/devices/mac taint.effect", s, &v);

    // POST /v1/runs with unknown kind
    let (s, v) = t
        .call(
            "POST",
            "/v1/runs",
            Some(agent),
            Some(json!({ "kind": "future_kind", "origin": "interactive" })),
        )
        .await;
    assert_rejected("POST /v1/runs kind", s, &v);

    // POST /v1/hosts/{host}/health with unknown AlertSeverity
    let (s, v) = t
        .call(
            "POST",
            "/v1/hosts/mac/health",
            None,
            Some(json!({
                "collector": "host",
                "alerts": [{
                    "name": "DiskHigh",
                    "severity": "future_severity",
                    "summary": "disk full"
                }]
            })),
        )
        .await;
    assert_rejected("POST /v1/hosts/mac/health alert.severity", s, &v);

    // POST /v1/agents with unknown Runtime
    let (s, v) = t
        .call(
            "POST",
            "/v1/agents",
            Some("pi:contract-unknown-runtime"),
            Some(json!({
                "id": "pi:contract-unknown-runtime",
                "runtime": "future_runtime",
                "device": "mac",
            })),
        )
        .await;
    assert_rejected("POST /v1/agents runtime", s, &v);

    // POST /v1/hosts/{host}/schedules with unknown ScheduleSource
    let (s, v) = t
        .call(
            "POST",
            "/v1/hosts/mac/schedules",
            None,
            Some(json!({
                "source": "future_source",
                "jobs": []
            })),
        )
        .await;
    assert_rejected("POST /v1/hosts/mac/schedules source", s, &v);
}
