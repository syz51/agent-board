//! Device capability registry, plane governance auth boundaries, injectable-clock staleness,
//! `X-Board-Features` header, and task routing fields.

use axum::body::Body;
use axum::http::Request;
use chrono::TimeDelta;
use serde_json::{Value, json};
use tower::ServiceExt as _;

use super::{REPO, T, USER, stale_after};

const ME: &str = "t3:me";

#[tokio::test]
async fn devices_enforce_admin_vs_self_auth_and_compute_status_with_clock() {
    let t = T::new();

    // Create a second device (`linux-runner`) as user.
    let created = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "linux-runner" })),
        )
        .await
        .1;
    let linux_token = created["token"].as_str().unwrap().to_owned();
    let linux_bearer = format!("Bearer {linux_token}");

    // Before any heartbeat, active devices are `offline` with default `runner` role.
    let list = t.ok("GET", "/v1/devices", None, None).await;
    let entries = list.as_array().unwrap();
    let names: Vec<&str> = entries
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["linux-runner", "mac", "phone"]);
    for d in entries {
        assert_eq!(d["role"], "runner");
        assert_eq!(d["status"], "offline");
        assert_eq!(d["drain"], false);
        assert_eq!(d["preference"], 0);
        assert_eq!(d["taints"], json!([]));
    }

    // Device token (`mac`) cannot call PATCH /v1/admin/devices/{name} — even on itself.
    let (code, err, v) = t
        .fail(
            "PATCH",
            "/v1/admin/devices/mac",
            None,
            Some(json!({ "role": "control", "taints": [], "preference": 50 })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // User sets control plane role + NoSchedule taint + preference + drain via admin PATCH.
    let (s, updated) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mac",
            Some(json!({
                "role": "control",
                "taints": [
                    { "key": "role", "value": "control", "effect": "no_schedule" }
                ],
                "preference": -10,
                "drain": true
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{updated}");
    assert_eq!(updated["role"], "control");
    assert_eq!(updated["preference"], -10);
    assert_eq!(updated["drain"], true);
    assert_eq!(
        updated["taints"],
        json!([{ "key": "role", "value": "control", "effect": "no_schedule" }])
    );

    // Trail Rule: admin update wrote a durable `device_updated` event.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=100", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let audit = events
        .iter()
        .find(|e| e["type"] == "device_updated")
        .expect("device_updated event recorded");
    assert_eq!(audit["actor"], "user");
    assert_eq!(audit["payload"]["device"], "mac");
    assert_eq!(
        audit["payload"]["fields"],
        json!(["role", "taints", "preference", "drain"])
    );

    // Tailscale browser user can also PATCH /v1/admin/devices/{name}.
    let (s, ts_updated) = t
        .send(
            "PATCH",
            "/v1/admin/devices/linux-runner",
            &[("tailscale-user-login", USER)],
            Some(json!({ "preference": 20 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ts_updated}");
    assert_eq!(ts_updated["preference"], 20);

    // Device token (`mac`) cannot heartbeat another device (`linux-runner`).
    let (code, err, v) = t
        .fail(
            "PUT",
            "/v1/devices/linux-runner/heartbeat",
            None,
            Some(json!({ "os": "linux", "arch": "x86_64" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // Device token (`mac`) heartbeats itself, including rogue admin fields in payload:
    // live fields update, admin fields (`role`, `taints`, `preference`, `drain`) stay untouched!
    let hb = t
        .ok(
            "PUT",
            "/v1/devices/mac/heartbeat",
            None,
            Some(json!({
                "os": "macos",
                "arch": "arm64",
                "capacity": { "weight_units": 12, "mem_gib": 48, "cpu_cores": 14 },
                "free_units": 8,
                "capabilities": ["os:macos", "tool:xcode", "os:macos"],
                "runners": ["acp", "deterministic", "t3"],
                "repos": ["git@github.com:Example/App.git", "https://github.com/example/app"],
                "protocol_features": ["v1-json", "sse-v1"],
                "role": "runner",
                "taints": [],
                "preference": 999,
                "drain": false
            })),
        )
        .await;
    assert_eq!(hb["status"], "online");
    assert_eq!(hb["os"], "macos");
    assert_eq!(hb["arch"], "arm64");
    assert_eq!(hb["capacity"]["weight_units"], 12);
    assert_eq!(hb["free_units"], 8);
    assert_eq!(hb["capabilities"], json!(["os:macos", "tool:xcode"]));
    assert_eq!(hb["repos"], json!(["github.com/example/app"]));
    assert_eq!(hb["role"], "control", "heartbeat must never modify role");
    assert_eq!(
        hb["taints"],
        json!([{ "key": "role", "value": "control", "effect": "no_schedule" }]),
        "heartbeat must never clear taints"
    );
    assert_eq!(
        hb["preference"], -10,
        "heartbeat must never modify preference"
    );
    assert_eq!(hb["drain"], true, "heartbeat must never modify drain");
    assert!(hb["heartbeat_at"].is_string());

    // `linux-runner` heartbeats with its own token.
    let (s, lhb) = t
        .send(
            "PUT",
            "/v1/devices/linux-runner/heartbeat",
            &[("authorization", linux_bearer.as_str())],
            Some(json!({
                "os": "linux",
                "arch": "x86_64",
                "capacity": { "weight_units": 8 },
                "free_units": 8,
                "runners": ["acp"]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{lhb}");
    assert_eq!(lhb["status"], "online");

    // Injectable clock: at +90s still online; at +91s transitions to stale.
    let status_of = |list: &Value, name: &str| {
        list.as_array()
            .unwrap()
            .iter()
            .find(|d| d["name"] == name)
            .unwrap()["status"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    t.advance(TimeDelta::seconds(90));
    let list = t.ok("GET", "/v1/devices", None, None).await;
    assert_eq!(status_of(&list, "mac"), "online");
    assert_eq!(status_of(&list, "phone"), "offline");

    t.advance(TimeDelta::seconds(1));
    let list = t.ok("GET", "/v1/devices", None, None).await;
    assert_eq!(status_of(&list, "mac"), "stale");
    assert_eq!(status_of(&list, "linux-runner"), "stale");

    // A `--user` token may also heartbeat a named device.
    let (s, uhb) = t
        .as_user(
            "PUT",
            "/v1/devices/mac/heartbeat",
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{uhb}");
    assert_eq!(uhb["status"], "online");

    // Revoked devices are hidden from GET /v1/devices, and recreating resets metadata.
    let (s, _) = t
        .as_user("DELETE", "/v1/admin/devices/linux-runner", None)
        .await;
    assert_eq!(s.as_u16(), 204);
    let list = t.ok("GET", "/v1/devices", None, None).await;
    assert!(
        !list
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["name"] == "linux-runner")
    );
    let (s, _) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "linux-runner" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let list = t.ok("GET", "/v1/devices", None, None).await;
    let recreated = list
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == "linux-runner")
        .unwrap();
    assert_eq!(recreated["status"], "offline");
    assert_eq!(recreated["preference"], 0);
    assert!(recreated.get("os").is_none());
}

#[tokio::test]
async fn server_refuses_unknown_open_enum_values_and_invalid_device_payloads() {
    let t = T::new();

    // Unknown DeviceRole -> 400 invalid
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mac",
            Some(json!({ "role": "quantum_node" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    // Unknown TaintEffect -> 400 invalid
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mac",
            Some(json!({
                "taints": [{ "key": "role", "value": "control", "effect": "evict_now" }]
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    // Out-of-range preference -> 400 invalid
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mac",
            Some(json!({ "preference": 5000 })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    // free_units > capacity.weight_units -> 400 invalid
    let (code, err, v) = t
        .fail(
            "PUT",
            "/v1/devices/mac/heartbeat",
            None,
            Some(json!({ "capacity": { "weight_units": 4 }, "free_units": 5 })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");

    // Local repo path in heartbeat -> 400 invalid
    let (code, err, v) = t
        .fail(
            "PUT",
            "/v1/devices/mac/heartbeat",
            None,
            Some(json!({ "repos": ["/tmp/local-repo"] })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");
}

#[tokio::test]
async fn every_response_and_healthz_advertise_x_board_features() {
    let t = T::new();
    let health = t.ok("GET", "/healthz", None, None).await;
    assert_eq!(
        health["features"],
        json!([
            "v1-json",
            "sse-v1",
            "device-caps-v1",
            "usage-buckets-v1",
            "runs-v1",
            "dispatch-claim-v1",
            "scheduler-telemetry-v1",
            "run-events-v1",
            "scheduler-autotune-v1",
            "device-rpc-v1",
            "health-schedules-v1",
            "secrets-v1"
        ])
    );

    for path in ["/healthz", "/v1/devices", "/v1/boards"] {
        let req = Request::builder().uri(path).body(Body::empty()).unwrap();
        let resp = t.app.clone().oneshot(req).await.unwrap();
        assert_eq!(
            resp.headers()[board_proto::FEATURES_HEADER]
                .to_str()
                .unwrap(),
            board_proto::SERVER_FEATURES,
            "{path}"
        );
    }
}

#[tokio::test]
async fn tasks_persist_validate_and_update_routing_fields_and_search_snippets() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;

    // Create task with all routing fields; repo URL normalizes cleanly.
    let created = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "agent": ME,
                "board": "factory",
                "title": "Compile release binary",
                "body": "Build the workspace crate with release optimizations",
                "repo": "git@github.com:Example/App.git",
                "weight": "heavy",
                "resource_units": 4,
                "requires": ["os:macos", "tool:xcode", "os:macos"],
                "tolerations": [
                    { "key": "weight", "value": "heavy", "effect": "prefer_no_schedule" }
                ],
                "conflict_keys": [
                    { "key": "repo:github.com/example/app:write", "max": 2 }
                ],
                "affinity": {
                    "prefer_device": "mac",
                    "prefer_warm_repo": true,
                    "preferred_devices": ["mac", "phone", "mac"]
                },
                "preferred_runner": "acp"
            })),
        )
        .await;
    let id = created["id"].as_str().unwrap().to_owned();
    assert_eq!(created["repo"], "github.com/example/app");
    assert_eq!(created["weight"], "heavy");
    assert_eq!(created["resource_units"], 4);
    assert_eq!(created["requires"], json!(["os:macos", "tool:xcode"]));
    assert_eq!(
        created["tolerations"],
        json!([{ "key": "weight", "value": "heavy", "effect": "prefer_no_schedule" }])
    );
    assert_eq!(
        created["conflict_keys"],
        json!([{ "key": "repo:github.com/example/app:write", "max": 2 }])
    );
    assert_eq!(
        created["affinity"],
        json!({
            "prefer_device": "mac",
            "prefer_warm_repo": true,
            "preferred_devices": ["mac", "phone"]
        })
    );
    assert_eq!(created["preferred_runner"], "acp");

    // GET /v1/tasks/{id} and GET /v1/tasks?q=... return routing fields + FTS snippet.
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    assert_eq!(detail["task"], created);
    let searched = t
        .ok("GET", "/v1/tasks?board=factory&q=optimizations", None, None)
        .await;
    let first = &searched.as_array().unwrap()[0];
    assert_eq!(first["id"], id);
    assert_eq!(first["weight"], "heavy");
    assert!(
        first["snippet"]
            .as_str()
            .unwrap()
            .contains("[optimizations]"),
        "{first}"
    );

    // PATCH updates subset of routing fields, clears others with null / [].
    let (s, patched) = t
        .patch(
            ME,
            &id,
            json!({
                "weight": "standard",
                "resource_units": null,
                "repo": null,
                "requires": [],
                "preferred_runner": "t3"
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{patched}");
    assert_eq!(patched["weight"], "standard");
    assert!(patched.get("resource_units").is_none());
    assert!(patched.get("repo").is_none());
    assert!(patched.get("requires").is_none());
    assert_eq!(patched["preferred_runner"], "t3");
    // Omitted routing fields stay intact.
    assert_eq!(
        patched["conflict_keys"],
        json!([{ "key": "repo:github.com/example/app:write", "max": 2 }])
    );

    // Validation refusals -> 400 invalid
    for bad in [
        json!({ "agent": ME, "board": "factory", "title": "Bad weight", "weight": "mega" }),
        json!({ "agent": ME, "board": "factory", "title": "Zero units", "resource_units": 0 }),
        json!({ "agent": ME, "board": "factory", "title": "Huge units", "resource_units": 65 }),
        json!({ "agent": ME, "board": "factory", "title": "Local repo", "repo": "/tmp/repo" }),
        json!({
            "agent": ME, "board": "factory", "title": "Bad tol",
            "tolerations": [{ "key": "role", "effect": "evict" }]
        }),
        json!({
            "agent": ME, "board": "factory", "title": "Zero conflict max",
            "conflict_keys": [{ "key": "k", "max": 0 }]
        }),
        json!({
            "agent": ME, "board": "factory", "title": "Dup conflict key",
            "conflict_keys": [{ "key": "k", "max": 1 }, { "key": "k", "max": 2 }]
        }),
        json!({
            "agent": ME, "board": "factory", "title": "Bad req",
            "requires": ["has space"]
        }),
    ] {
        let (code, err, v) = t.fail("POST", "/v1/tasks", Some(ME), Some(bad)).await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");
    }
}

#[tokio::test]
async fn unrelated_updates_preserve_unknown_future_open_enum_values_on_rollback() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;
    let id = t.task(ME, "factory", "Future task").await;

    // Simulate a rolled-back server reading future enum values written by a newer server.
    t.exec(&format!(
        "UPDATE tasks SET weight = 'xlarge', \
         tolerations_json = '[{{\"key\":\"gpu\",\"effect\":\"no_execute\"}}]' \
         WHERE id = '{id}'; \
         UPDATE devices SET role = 'edge_gpu', \
         taints_json = '[{{\"key\":\"gpu\",\"effect\":\"no_execute\"}}]' \
         WHERE name = 'mac';"
    ));

    // Unrelated PATCH to the task (title only) must not overwrite weight or tolerations_json.
    let (s, patched) = t.patch(ME, &id, json!({ "title": "Renamed" })).await;
    assert_eq!(s.as_u16(), 200, "{patched}");
    assert_eq!(patched["weight"], "unknown");
    assert_eq!(
        t.strings(&format!("SELECT weight FROM tasks WHERE id = '{id}'")),
        ["xlarge"]
    );
    assert_eq!(
        t.strings(&format!(
            "SELECT tolerations_json FROM tasks WHERE id = '{id}'"
        )),
        [r#"[{"key":"gpu","effect":"no_execute"}]"#]
    );

    // Unrelated PATCH to the device (drain only) must not overwrite role or taints_json,
    // nor emit "unknown" in the device_updated audit event.
    let (s, updated) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mac",
            Some(json!({ "drain": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{updated}");
    assert_eq!(updated["drain"], true);
    assert_eq!(
        t.strings("SELECT role FROM devices WHERE name = 'mac'"),
        ["edge_gpu"]
    );
    assert_eq!(
        t.strings("SELECT taints_json FROM devices WHERE name = 'mac'"),
        [r#"[{"key":"gpu","effect":"no_execute"}]"#]
    );
    let events = t
        .ok("GET", "/v1/events?since=0&limit=100", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let audit = events
        .iter()
        .rev()
        .find(|e| e["type"] == "device_updated")
        .unwrap();
    assert_eq!(audit["payload"]["fields"], json!(["drain"]));
    assert!(audit["payload"].get("role").is_none(), "{audit}");
    assert!(audit["payload"].get("taints").is_none(), "{audit}");
}

#[tokio::test]
async fn devices_distinguish_telemetry_control_hosts_token_identities_and_offline_runners() {
    let t = T::new();

    // Register a control host (`board-host`), a service_host (`worker-host`), token-only identities
    // (`mcp-http` via `--user` + `control`, `air-user` via `--user` with default runner role),
    // and an enrolled runner (`linux-idle`) with no heartbeat.
    for (name, user, role, taint) in [
        ("board-host", false, Some("control"), true),
        ("worker-host", false, Some("service_host"), true),
        ("mcp-http", true, Some("control"), true),
        ("air-user", true, None, false),
        ("linux-idle", false, None, false),
    ] {
        if user {
            t.state
                .create_device(&name.parse().unwrap(), true)
                .expect("create --user device");
        } else {
            let (s, created) = t
                .as_user("POST", "/v1/admin/devices", Some(json!({ "name": name })))
                .await;
            assert_eq!(s.as_u16(), 200, "{name}: {created}");
        }
        if let Some(role) = role {
            let mut body = json!({ "role": role });
            if taint {
                body["taints"] = json!([{
                    "key": "role",
                    "value": role,
                    "effect": "no_schedule"
                }]);
            }
            let (s, patched) = t
                .as_user("PATCH", &format!("/v1/admin/devices/{name}"), Some(body))
                .await;
            assert_eq!(s.as_u16(), 200, "{name}: {patched}");
        }
    }

    // Push fresh host telemetry for `board-host` (control, ttl 300s), `worker-host` (service_host, ttl 300s),
    // and `linux-idle` (runner, ttl 300s — runner must still stay offline without `board watch`).
    for host in ["board-host", "worker-host", "linux-idle"] {
        t.as_user(
            "POST",
            &format!("/v1/hosts/{host}/health"),
            Some(json!({
                "collector": "host",
                "ttl_secs": 300
            })),
        )
        .await;
    }

    let by_name = |list: &Value, name: &str| -> Value {
        list.as_array()
            .unwrap()
            .iter()
            .find(|d| d["name"] == name)
            .cloned()
            .unwrap_or_else(|| panic!("missing device {name} in {list}"))
    };

    // At T+0: telemetry control/service_host are online with status_source="telemetry",
    // token-only identities are status_source="token_only", and non-heartbeating runners stay
    // status_source="heartbeat" + status="offline".
    let list = t.ok("GET", "/v1/devices", None, None).await;
    for (host, expected_role) in [("board-host", "control"), ("worker-host", "service_host")] {
        let d = by_name(&list, host);
        assert_eq!(d["role"], expected_role);
        assert_eq!(d["status"], "online", "{d}");
        assert_eq!(d["status_source"], "telemetry", "{d}");
        assert!(d.get("heartbeat_at").is_none(), "{d}");
        assert!(d["telemetry_at"].is_string(), "{d}");
        assert_eq!(d["runners"], json!([]), "{d}");
        assert_eq!(
            d["taints"],
            json!([{ "key": "role", "value": expected_role, "effect": "no_schedule" }]),
            "{d}"
        );
    }
    for name in ["mcp-http", "air-user", "phone"] {
        let d = by_name(&list, name);
        assert_eq!(d["status"], "offline", "{d}");
        assert_eq!(d["status_source"], "token_only", "{d}");
        assert!(d.get("heartbeat_at").is_none(), "{d}");
        assert!(d.get("telemetry_at").is_none(), "{d}");
    }
    let runner_with_telemetry = by_name(&list, "linux-idle");
    assert_eq!(runner_with_telemetry["role"], "runner");
    assert_eq!(runner_with_telemetry["status"], "offline");
    assert_eq!(runner_with_telemetry["status_source"], "heartbeat");
    assert!(runner_with_telemetry["telemetry_at"].is_string());

    let plain_runner = by_name(&list, "mac");
    assert_eq!(plain_runner["status"], "offline");
    assert_eq!(plain_runner["status_source"], "heartbeat");
    assert!(plain_runner.get("telemetry_at").is_none());

    // POST /v1/health/refresh must NOT attempt device RPC against telemetry-only hosts.
    let (s, refreshed) = t.as_user("POST", "/v1/health/refresh", None).await;
    assert_eq!(s.as_u16(), 200, "{refreshed}");
    assert_eq!(refreshed["triggered"], json!([]), "{refreshed}");
    assert_eq!(refreshed["failed"], json!([]), "{refreshed}");

    // At T+301s (past 1x ttl_secs, within 3x ttl_secs grace): telemetry hosts flip to stale.
    t.advance(TimeDelta::seconds(301));
    let list = t.ok("GET", "/v1/devices", None, None).await;
    for host in ["board-host", "worker-host"] {
        let d = by_name(&list, host);
        assert_eq!(d["status"], "stale", "{d}");
        assert_eq!(d["status_source"], "telemetry", "{d}");
    }

    // At T+901s (past 3x ttl_secs grace): telemetry hosts flip to offline.
    t.advance(TimeDelta::seconds(600));
    let list = t.ok("GET", "/v1/devices", None, None).await;
    for host in ["board-host", "worker-host"] {
        let d = by_name(&list, host);
        assert_eq!(d["status"], "offline", "{d}");
        assert_eq!(d["status_source"], "telemetry", "{d}");
    }

    // Fresh telemetry brings `board-host` right back to online.
    t.as_user(
        "POST",
        "/v1/hosts/board-host/health",
        Some(json!({ "collector": "host", "ttl_secs": 300 })),
    )
    .await;
    let list = t.ok("GET", "/v1/devices", None, None).await;
    assert_eq!(by_name(&list, "board-host")["status"], "online");
    assert_eq!(by_name(&list, "board-host")["status_source"], "telemetry");
    assert_eq!(by_name(&list, "worker-host")["status"], "offline");
}

#[tokio::test]
async fn wait_for_device_parks_excludes_ready_and_auto_unparks_on_heartbeat_online() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("dev-wait", &[REPO]).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/dev-wait",
            Some(json!({ "autopilot": true, "parallel_tasks": 4 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let create_dev = |name: &'static str, sleepable: bool| {
        let t = &t;
        async move {
            let created = t
                .as_user("POST", "/v1/admin/devices", Some(json!({ "name": name })))
                .await
                .1;
            let token = created["token"].as_str().unwrap().to_owned();
            if sleepable {
                let (s, upd) = t
                    .as_user(
                        "PATCH",
                        &format!("/v1/admin/devices/{name}"),
                        Some(json!({ "sleepable": true })),
                    )
                    .await;
                assert_eq!(s.as_u16(), 200, "{upd}");
            }
            format!("Bearer {token}")
        }
    };

    let laptop_auth = create_dev("laptop-pro", true).await;
    let vps_auth = create_dev("runner-vps", false).await;
    let sleep_mac_auth = create_dev("sleep-mac", true).await;
    let guard_mac_auth = create_dev("guard-mac", true).await;
    let stale_mac_auth = create_dev("stale-mac", true).await;

    // Online VPS runner (cannot spoof `device:laptop-pro`).
    let (s, _) = t
        .send(
            "PUT",
            "/v1/devices/runner-vps/heartbeat",
            &[("authorization", vps_auth.as_str())],
            Some(json!({
                "os": "linux",
                "arch": "x86_64",
                "capacity": { "weight_units": 8 },
                "free_units": 8,
                "capabilities": ["os:linux", "device:laptop-pro"],
                "runners": ["acp", "deterministic"],
                "repos": [REPO]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // 1. Validation: unknown device, claim+wait_for_device, wait_for_device on doing/closed.
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "dev-wait",
                "agent": ME,
                "title": "Bad device wait",
                "wait_for_device": "no-such-device"
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");

    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "dev-wait",
                "agent": ME,
                "title": "Cannot claim while waiting",
                "claim": true,
                "wait_for_device": "laptop-pro"
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid_transition"), "{v}");

    // 2. Worker claims task, parks as `blocked` with `wait_for_device` (no `blocked_reason`
    //    needed, preserving `auto = true`) and a second task with an optional `blocked_reason`.
    let t_blocked = t.task(ME, "dev-wait", "Needs sleeping laptop").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_blocked}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    // Refuses setting wait_for_device while remaining in `doing`.
    let doing_ver = t.get_task(&t_blocked).await["version"].as_i64().unwrap();
    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/tasks/{t_blocked}"),
            Some(ME),
            Some(json!({
                "agent": ME,
                "version": doing_ver,
                "wait_for_device": "laptop-pro"
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");

    // Park doing -> blocked with `wait_for_device` + `requires: ["device:laptop-pro"]` (no reason).
    let (s, parked) = t
        .patch(
            ME,
            &t_blocked,
            json!({
                "status": "blocked",
                "wait_for_device": "laptop-pro",
                "requires": ["device:laptop-pro"]
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{parked}");
    assert_eq!(parked["status"], "blocked");
    assert_eq!(parked["wait_for_device"], "laptop-pro");
    assert_eq!(parked["auto"], true);
    assert_eq!(parked["ready"], false);

    // Park a second task with `blocked_reason` + `wait_for_device` (also auto=true).
    let t_blocked_reason = t.task(ME, "dev-wait", "Needs laptop with note").await;
    let (s, parked_reason) = t
        .patch(
            ME,
            &t_blocked_reason,
            json!({
                "status": "blocked",
                "blocked_reason": "laptop-pro is asleep",
                "wait_for_device": "laptop-pro"
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{parked_reason}");
    assert_eq!(parked_reason["blocked_reason"], "laptop-pro is asleep");
    assert_eq!(parked_reason["wait_for_device"], "laptop-pro");

    // Open task with `wait_for_device`: excluded from `ready` and cannot be claimed.
    let t_open_wait = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "dev-wait",
                "agent": ME,
                "title": "Open wait on laptop",
                "wait_for_device": "laptop-pro"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let open_wait = t.get_task(&t_open_wait).await;
    assert_eq!(open_wait["status"], "open");
    assert_eq!(open_wait["ready"], false);
    assert_eq!(open_wait["wait_for_device"], "laptop-pro");

    let ready_list = t
        .ok("GET", "/v1/tasks?board=dev-wait&ready=true", None, None)
        .await;
    assert_eq!(ready_list.as_array().unwrap().len(), 0, "{ready_list}");

    let (code, err, v) = t
        .fail(
            "POST",
            &format!("/v1/tasks/{t_open_wait}/claim"),
            Some(ME),
            Some(json!({ "agent": ME })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid_transition"), "{v}");

    // Dispatch claim from online `runner-vps` claims nothing while tasks wait on `laptop-pro`.
    let (s, claim_vps) = t
        .send(
            "POST",
            "/v1/dispatch/claim",
            &[("authorization", vps_auth.as_str())],
            Some(json!({
                "device": "runner-vps",
                "free_units": 8,
                "max_claims": 4,
                "supported_kinds": ["worker"],
                "capabilities": ["os:linux", "device:laptop-pro"],
                "runners": ["acp"],
                "repos": [REPO]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{claim_vps}");
    assert_eq!(claim_vps["claimed"], json!([]));

    // `laptop-pro` heartbeats online (without sending `device:laptop-pro` explicitly —
    // verifying server-side `device:<name>` identity matching too!).
    let (s, hb) = t
        .send(
            "PUT",
            "/v1/devices/laptop-pro/heartbeat",
            &[("authorization", laptop_auth.as_str())],
            Some(json!({
                "os": "macos",
                "arch": "arm64",
                "capacity": { "weight_units": 8 },
                "free_units": 8,
                "capabilities": ["os:macos", "arch:arm64"],
                "runners": ["acp", "deterministic"],
                "repos": [REPO]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{hb}");
    assert_eq!(hb["status"], "online");

    // All three tasks waiting on `laptop-pro` automatically unparked!
    for tid in [&t_blocked, &t_blocked_reason, &t_open_wait] {
        let after = t.get_task(tid).await;
        assert_eq!(after["status"], "open", "{tid}: {after}");
        assert_eq!(after["owner"], Value::Null, "{tid}: {after}");
        assert_eq!(after["blocked_reason"], Value::Null, "{tid}: {after}");
        assert!(after.get("wait_for_device").is_none(), "{tid}: {after}");
        assert_eq!(after["auto"], true, "{tid}: {after}");
        assert_eq!(after["ready"], true, "{tid}: {after}");
    }

    // Trail Rule: `task_updated` event recorded with `device`, `reason = "device_online"`,
    // `previous_device_status = "offline"`, and changed fields.
    let events = t
        .ok(
            "GET",
            "/v1/events?board=dev-wait&since=0&limit=200",
            None,
            None,
        )
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let unpark_ev = events
        .iter()
        .find(|e| {
            e["type"] == "task_updated"
                && e["task"] == t_blocked
                && e["payload"]["reason"] == "device_online"
        })
        .expect("Trail Rule task_updated event for unparked task");
    assert_eq!(unpark_ev["actor"], "server");
    assert_eq!(unpark_ev["payload"]["device"], "laptop-pro");
    assert_eq!(unpark_ev["payload"]["previous_device_status"], "offline");
    assert_eq!(unpark_ev["payload"]["from"], "blocked");
    assert_eq!(unpark_ev["payload"]["to"], "open");
    assert_eq!(unpark_ev["payload"]["wait_for_device"], Value::Null);

    // `runner-vps` STILL cannot claim `t_blocked` (even with spoofed `device:laptop-pro`)
    // whereas `laptop-pro` CAN claim `t_blocked`!
    let (s, claim_vps2) = t
        .send(
            "POST",
            "/v1/dispatch/claim",
            &[("authorization", vps_auth.as_str())],
            Some(json!({
                "device": "runner-vps",
                "free_units": 8,
                "max_claims": 1,
                "supported_kinds": ["worker"],
                "capabilities": ["os:linux", "device:laptop-pro"],
                "runners": ["acp"],
                "repos": [REPO]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{claim_vps2}");
    let vps_claimed_ids: Vec<&str> = claim_vps2["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["task_id"].as_str())
        .collect();
    assert!(
        !vps_claimed_ids.contains(&t_blocked.as_str()),
        "runner-vps must never claim device:laptop-pro task even with spoofed cap: {claim_vps2}"
    );

    let (s, claim_laptop) = t
        .send(
            "POST",
            "/v1/dispatch/claim",
            &[("authorization", laptop_auth.as_str())],
            Some(json!({
                "device": "laptop-pro",
                "free_units": 8,
                "max_claims": 4,
                "supported_kinds": ["worker"],
                "capabilities": ["os:macos", "arch:arm64"],
                "runners": ["acp"],
                "repos": [REPO]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{claim_laptop}");
    let laptop_claimed_ids: Vec<&str> = claim_laptop["claimed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["task_id"].as_str())
        .collect();
    assert!(
        laptop_claimed_ids.contains(&t_blocked.as_str()),
        "laptop-pro must claim unparked device:laptop-pro task: {claim_laptop}"
    );

    // 3. `review` tasks (both `review -> blocked` and `review` with `wait_for_device`) return
    //    to `review` with owner preserved; `auto=false` tasks preserve `auto=false`.
    let t_rev_blocked = t.task(ME, "dev-wait", "Review parked as blocked").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_rev_blocked}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    t.patch(ME, &t_rev_blocked, json!({ "status": "review" }))
        .await;
    let (s, rb) = t
        .patch(
            ME,
            &t_rev_blocked,
            json!({ "status": "blocked", "wait_for_device": "sleep-mac" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{rb}");
    assert_eq!(rb["status"], "blocked");
    assert_eq!(rb["owner"], ME);

    let t_rev_stay = t.task(ME, "dev-wait", "Review staying in review").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_rev_stay}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    t.patch(ME, &t_rev_stay, json!({ "status": "review" }))
        .await;
    let (s, rs) = t
        .patch(ME, &t_rev_stay, json!({ "wait_for_device": "sleep-mac" }))
        .await;
    assert_eq!(s.as_u16(), 200, "{rs}");
    assert_eq!(rs["status"], "review");
    assert_eq!(rs["wait_for_device"], "sleep-mac");

    let t_manual = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "dev-wait",
                "agent": ME,
                "title": "Manual auto=false wait",
                "auto": false,
                "wait_for_device": "sleep-mac"
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // `sleep-mac` wakes up -> review tasks return/stay in `review`, `auto=false` stays false.
    let (s, _) = t
        .send(
            "PUT",
            "/v1/devices/sleep-mac/heartbeat",
            &[("authorization", sleep_mac_auth.as_str())],
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let rb_after = t.get_task(&t_rev_blocked).await;
    assert_eq!(rb_after["status"], "review", "{rb_after}");
    assert_eq!(rb_after["owner"], ME);
    assert!(rb_after.get("wait_for_device").is_none());
    assert_eq!(rb_after["auto"], true);

    let rs_after = t.get_task(&t_rev_stay).await;
    assert_eq!(rs_after["status"], "review", "{rs_after}");
    assert!(rs_after.get("wait_for_device").is_none());

    let manual_after = t.get_task(&t_manual).await;
    assert_eq!(manual_after["status"], "open");
    assert_eq!(
        manual_after["auto"], false,
        "must never flip auto=false to true"
    );
    assert!(manual_after.get("wait_for_device").is_none());

    // 4. Safety guards: tasks with an open `ask_user`, an undone blocker, or a dropped blocker
    //    are NEVER prematurely resumed when the device heartbeats online.
    let t_with_ask = t.task(ME, "dev-wait", "Held by ask and sleep").await;
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(ME),
            Some(json!({
                "board": "dev-wait",
                "task": t_with_ask,
                "agent": ME,
                "kind": "decision",
                "question": "Proceed after wake?",
                "options": ["Yes", "No"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    t.patch(
        ME,
        &t_with_ask,
        json!({ "status": "blocked", "wait_for_device": "guard-mac" }),
    )
    .await;

    let blocker_open = t.task(ME, "dev-wait", "Undone blocker").await;
    let t_with_blocker = t.task(ME, "dev-wait", "Held by undone blocker").await;
    t.patch(
        ME,
        &t_with_blocker,
        json!({
            "status": "blocked",
            "blockers": [blocker_open],
            "wait_for_device": "guard-mac"
        }),
    )
    .await;

    let blocker_dropped = t.task(ME, "dev-wait", "Dropped blocker").await;
    t.patch(
        ME,
        &blocker_dropped,
        json!({ "status": "dropped", "reason": "obsolete" }),
    )
    .await;
    let t_with_dropped = t.task(ME, "dev-wait", "Held by dropped blocker").await;
    t.patch(
        ME,
        &t_with_dropped,
        json!({
            "status": "blocked",
            "blockers": [blocker_dropped],
            "wait_for_device": "guard-mac"
        }),
    )
    .await;

    // `guard-mac` heartbeats online -> none of the 3 guarded tasks may resume!
    let (s, _) = t
        .send(
            "PUT",
            "/v1/devices/guard-mac/heartbeat",
            &[("authorization", guard_mac_auth.as_str())],
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    for tid in [&t_with_ask, &t_with_blocker, &t_with_dropped] {
        let cur = t.get_task(tid).await;
        assert_eq!(cur["status"], "blocked", "must not resume {tid}: {cur}");
        assert_eq!(cur["wait_for_device"], "guard-mac", "{tid}: {cur}");
    }

    // Answer the ask and complete `blocker_open` -> next heartbeat unparks those two, while
    // `t_with_dropped` STILL remains blocked because dropped blockers never auto-unblock.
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
        &format!("/v1/tasks/{blocker_open}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    let blocker_ver = t.get_task(&blocker_open).await["version"].as_i64().unwrap();
    t.ok(
        "POST",
        &format!("/v1/tasks/{blocker_open}/done"),
        Some(ME),
        Some(json!({
            "agent": ME,
            "version": blocker_ver,
            "evidence": [{ "kind": "check", "value": "cargo test", "exit_code": 0 }]
        })),
    )
    .await;

    let (s, _) = t
        .send(
            "PUT",
            "/v1/devices/guard-mac/heartbeat",
            &[("authorization", guard_mac_auth.as_str())],
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(t.get_task(&t_with_ask).await["status"], "open");
    assert_eq!(t.get_task(&t_with_blocker).await["status"], "open");
    assert_eq!(t.get_task(&t_with_dropped).await["status"], "blocked");

    // 5. Stale -> online transition with injectable clock + drain gating.
    let (s, _) = t
        .send(
            "PUT",
            "/v1/devices/stale-mac/heartbeat",
            &[("authorization", stale_mac_auth.as_str())],
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    t.advance(TimeDelta::seconds(120));
    let t_stale = t
        .task(ME, "dev-wait", "Parked while stale-mac asleep")
        .await;
    t.patch(
        ME,
        &t_stale,
        json!({ "status": "blocked", "wait_for_device": "stale-mac" }),
    )
    .await;
    // Mark `stale-mac` draining -> heartbeat while draining must not unpark yet.
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/stale-mac",
            Some(json!({ "drain": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, _) = t
        .send(
            "PUT",
            "/v1/devices/stale-mac/heartbeat",
            &[("authorization", stale_mac_auth.as_str())],
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(t.get_task(&t_stale).await["status"], "blocked");
    // Clearing `drain` while online unparks the waiting task immediately.
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/stale-mac",
            Some(json!({ "drain": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let stale_after = t.get_task(&t_stale).await;
    assert_eq!(stale_after["status"], "open", "{stale_after}");
    assert!(stale_after.get("wait_for_device").is_none());
}

#[tokio::test]
async fn take_refuses_review_task_parked_on_wait_for_device() {
    const OTHER: &str = "t3:other";

    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("dev-take", &[REPO]).await;

    let created = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "sleep-mac" })),
        )
        .await
        .1;
    let sleep_mac_auth = format!("Bearer {}", created["token"].as_str().unwrap());

    // Review task parked on `wait_for_device` owned by ME.
    let review_id = t.task(ME, "dev-take", "Review parked on device").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{review_id}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    t.patch(ME, &review_id, json!({ "status": "review" })).await;
    let (s, parked_review) = t
        .patch(ME, &review_id, json!({ "wait_for_device": "sleep-mac" }))
        .await;
    assert_eq!(s.as_u16(), 200, "{parked_review}");
    assert_eq!(parked_review["status"], "review");
    assert_eq!(parked_review["wait_for_device"], "sleep-mac");

    // Blocked task parked on `wait_for_device` owned by ME (take keeps it blocked).
    let blocked_id = t.task(ME, "dev-take", "Blocked parked on device").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{blocked_id}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    let (s, parked_blocked) = t
        .patch(
            ME,
            &blocked_id,
            json!({ "status": "blocked", "wait_for_device": "sleep-mac" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{parked_blocked}");
    assert_eq!(parked_blocked["status"], "blocked");
    assert_eq!(parked_blocked["wait_for_device"], "sleep-mac");

    // Make ME stale so OTHER is eligible to take both tasks.
    t.advance(stale_after() + TimeDelta::minutes(1));
    t.register(OTHER, Some(REPO), None).await;

    // Taking the review task would move it to `doing`; must be refused while `wait_for_device`
    // is set so a `doing` task never retains a stale `wait_for_device`/`wait_resume_status`.
    let (code, err, v) = t
        .fail(
            "POST",
            &format!("/v1/tasks/{review_id}/take"),
            Some(OTHER),
            Some(json!({ "agent": OTHER })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid_transition"), "{v}");
    assert!(
        v["message"].as_str().unwrap().contains("sleep-mac"),
        "refusal should name waiting device: {v}"
    );
    assert!(
        v["next"].as_str().unwrap().contains("wait_for_device=none"),
        "refusal hint should show how to clear wait_for_device: {v}"
    );

    let after_refusal = t.get_task(&review_id).await;
    assert_eq!(after_refusal["status"], "review", "{after_refusal}");
    assert_eq!(after_refusal["owner"], ME, "{after_refusal}");
    assert_eq!(
        after_refusal["wait_for_device"], "sleep-mac",
        "{after_refusal}"
    );

    // Taking a blocked task keeps it `blocked`, so `wait_for_device` remains intact.
    let taken_blocked = t
        .ok(
            "POST",
            &format!("/v1/tasks/{blocked_id}/take"),
            Some(OTHER),
            Some(json!({ "agent": OTHER })),
        )
        .await;
    assert_eq!(taken_blocked["status"], "blocked", "{taken_blocked}");
    assert_eq!(taken_blocked["owner"], OTHER, "{taken_blocked}");
    assert_eq!(
        taken_blocked["wait_for_device"], "sleep-mac",
        "{taken_blocked}"
    );

    // Once `sleep-mac` heartbeats online, `review_id` is unparked and OTHER can take it into
    // `doing` cleanly with no stale `wait_for_device`.
    let (s, _) = t
        .send(
            "PUT",
            "/v1/devices/sleep-mac/heartbeat",
            &[("authorization", sleep_mac_auth.as_str())],
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let unparked = t.get_task(&review_id).await;
    assert_eq!(unparked["status"], "review", "{unparked}");
    assert!(unparked.get("wait_for_device").is_none(), "{unparked}");

    let taken_review = t
        .ok(
            "POST",
            &format!("/v1/tasks/{review_id}/take"),
            Some(OTHER),
            Some(json!({ "agent": OTHER })),
        )
        .await;
    assert_eq!(taken_review["status"], "doing", "{taken_review}");
    assert_eq!(taken_review["owner"], OTHER, "{taken_review}");
    assert!(
        taken_review.get("wait_for_device").is_none(),
        "{taken_review}"
    );
}

#[tokio::test]
async fn done_refuses_unowned_tasks_parked_on_wait_for_device() {
    const OTHER: &str = "t3:other";

    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.register(OTHER, Some(REPO), None).await;
    t.board("dev-done", &[REPO]).await;

    let created = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "sleep-mac" })),
        )
        .await
        .1;
    let sleep_mac_auth = format!("Bearer {}", created["token"].as_str().unwrap());

    // 1. Unowned open task parked on `wait_for_device`.
    let open_id = t
        .task_with(
            ME,
            json!({
                "board": "dev-done",
                "title": "Open parked on device",
                "wait_for_device": "sleep-mac",
            }),
        )
        .await;

    // 2. Unowned blocked task parked on `wait_for_device` (no blocked_reason, no blockers).
    let blocked_id = t.task(ME, "dev-done", "Blocked parked on device").await;
    let (s, parked_blocked) = t
        .patch(
            ME,
            &blocked_id,
            json!({ "status": "blocked", "wait_for_device": "sleep-mac" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{parked_blocked}");
    assert_eq!(parked_blocked["status"], "blocked");
    assert!(parked_blocked["owner"].is_null());
    assert_eq!(parked_blocked["wait_for_device"], "sleep-mac");

    // `done` must reject both while `sleep-mac` is still offline, preserving status,
    // null owner, and `wait_for_device` without emitting `task_claimed` or `task_done`.
    for (tid, expected_status) in [(&open_id, "open"), (&blocked_id, "blocked")] {
        let (s, v) = t.done(OTHER, tid, super::check(0)).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid_transition")),
            "{tid}: {v}"
        );
        assert!(
            v["message"].as_str().unwrap().contains("sleep-mac"),
            "{tid}: refusal should name waiting device: {v}"
        );
        assert!(
            v["next"].as_str().unwrap().contains("wait_for_device=none"),
            "{tid}: refusal hint should show how to clear wait_for_device: {v}"
        );

        let after = t.get_task(tid).await;
        assert_eq!(after["status"], expected_status, "{tid}: {after}");
        assert!(after["owner"].is_null(), "{tid}: {after}");
        assert_eq!(after["wait_for_device"], "sleep-mac", "{tid}: {after}");
    }

    let events = t
        .ok(
            "GET",
            "/v1/events?board=dev-done&since=0&limit=200",
            None,
            None,
        )
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        !events
            .iter()
            .any(|e| e["type"] == "task_claimed" || e["type"] == "task_done"),
        "refused done must not emit task_claimed or task_done: {events:?}"
    );

    // Once `sleep-mac` heartbeats online and clears `wait_for_device`, unowned `done` succeeds.
    let (s, _) = t
        .send(
            "PUT",
            "/v1/devices/sleep-mac/heartbeat",
            &[("authorization", sleep_mac_auth.as_str())],
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    for tid in [&open_id, &blocked_id] {
        let unparked = t.get_task(tid).await;
        assert!(
            unparked.get("wait_for_device").is_none(),
            "{tid}: {unparked}"
        );

        let (s, done_task) = t.done(OTHER, tid, super::check(0)).await;
        assert_eq!(s.as_u16(), 200, "{tid}: {done_task}");
        assert_eq!(done_task["status"], "done", "{tid}: {done_task}");
        assert_eq!(done_task["owner"], OTHER, "{tid}: {done_task}");
        assert!(
            done_task.get("wait_for_device").is_none(),
            "{tid}: {done_task}"
        );
    }
}

#[tokio::test]
async fn approved_drain_toggles_drain_with_audit_trail_guards_and_unparks_waiting_tasks() {
    let t = T::new();
    t.board("dev-drain", &[REPO]).await;
    t.register(ME, Some(REPO), Some("main")).await;

    // Provision a scoped `--approver` token.
    let (s, created) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mac-approver", "approver": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{created}");
    let approver_bearer = format!("Bearer {}", created["token"].as_str().unwrap());
    let approver_headers = [
        ("authorization", approver_bearer.as_str()),
        ("x-board-agent", ME),
    ];

    // Heartbeat `mac` online so undraining exercises `unpark_tasks_waiting_for_device`.
    let hb = t
        .ok(
            "PUT",
            "/v1/devices/mac/heartbeat",
            None,
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(hb["status"], "online");
    assert_eq!(hb["drain"], false);

    // 1. Regular device token is refused with 403 forbidden.
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/admin/devices/mac/approved-drain",
            Some(ME),
            Some(json!({ "said": "drain mac", "drain": true })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // 2. Empty `said`, missing `X-Board-Agent`, unknown fields, and unknown device are refused.
    let (s, v) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-drain",
            &approver_headers,
            Some(json!({ "said": "   ", "drain": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    let (s, v) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-drain",
            &[("authorization", approver_bearer.as_str())],
            Some(json!({ "said": "drain mac", "drain": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    let (s, v) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-drain",
            &approver_headers,
            Some(json!({ "said": "drain mac", "drain": true, "role": "control" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    let (s, v) = t
        .send(
            "POST",
            "/v1/admin/devices/no-such-device/approved-drain",
            &approver_headers,
            Some(json!({ "said": "drain ghost", "drain": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (404, Some("not_found")),
        "{v}"
    );

    // 3. Approver token drains `mac` and records an audited `device_updated` event.
    let (s, drained) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-drain",
            &approver_headers,
            Some(json!({ "said": "please drain mac now", "drain": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{drained}");
    assert_eq!(drained["name"], "mac");
    assert_eq!(drained["drain"], true);

    // 4. Idempotent re-drain still records an audit event with empty `fields`.
    let (s, again) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-drain",
            &approver_headers,
            Some(json!({ "said": "keep mac drained", "drain": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{again}");
    assert_eq!(again["drain"], true);

    // 5. Park a task waiting for `mac` while it is drained; undraining online `mac` via
    //    `approved-drain` automatically unparks the task!
    let waiting = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "dev-drain",
                "agent": ME,
                "title": "Needs undrained mac",
                "wait_for_device": "mac"
            })),
        )
        .await;
    let waiting_id = waiting["id"].as_str().unwrap().to_owned();
    assert_eq!(waiting["wait_for_device"], "mac");

    let (s, undrained) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-drain",
            &approver_headers,
            Some(json!({ "said": "undrain mac, maintenance done", "drain": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{undrained}");
    assert_eq!(undrained["drain"], false);

    let unparked = t.get_task(&waiting_id).await;
    assert!(
        unparked.get("wait_for_device").is_none(),
        "undraining online device via approved-drain must unpark waiting tasks: {unparked}"
    );

    // 6. Tailscale user session with X-Board-Agent is also accepted (without approver_device).
    let (s, ts_drained) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-drain",
            &[("tailscale-user-login", USER), ("x-board-agent", ME)],
            Some(json!({ "said": "drain via tailscale", "drain": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ts_drained}");
    assert_eq!(ts_drained["drain"], true);

    // Verify all 4 durable `device_updated` audit events.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=200", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let drain_events: Vec<&Value> = events
        .iter()
        .filter(|e| e["type"] == "device_updated")
        .collect();
    assert_eq!(drain_events.len(), 4, "{drain_events:?}");

    assert_eq!(drain_events[0]["actor"], ME);
    assert_eq!(drain_events[0]["payload"]["device"], "mac");
    assert_eq!(
        drain_events[0]["payload"]["approver_device"],
        "mac-approver"
    );
    assert_eq!(drain_events[0]["payload"]["approved"], "said");
    assert_eq!(drain_events[0]["payload"]["said"], "please drain mac now");
    assert_eq!(drain_events[0]["payload"]["drain"], true);
    assert_eq!(drain_events[0]["payload"]["drain_from"], false);
    assert_eq!(drain_events[0]["payload"]["fields"], json!(["drain"]));

    assert_eq!(drain_events[1]["payload"]["fields"], json!([]));
    assert_eq!(drain_events[1]["payload"]["drain"], true);
    assert_eq!(drain_events[1]["payload"]["drain_from"], true);

    assert_eq!(drain_events[2]["payload"]["drain"], false);
    assert_eq!(drain_events[2]["payload"]["drain_from"], true);
    assert_eq!(drain_events[2]["payload"]["fields"], json!(["drain"]));

    assert_eq!(drain_events[3]["payload"]["said"], "drain via tailscale");
    assert!(drain_events[3]["payload"].get("approver_device").is_none());
}

#[tokio::test]
async fn approved_update_device_works_and_records_audit_trail() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("dev-update", &[REPO]).await;

    let (s, approver) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mac-approver", "approver": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{approver}");
    let approver_bearer = format!("Bearer {}", approver["token"].as_str().unwrap());
    let approver_headers = [
        ("authorization", approver_bearer.as_str()),
        ("x-board-agent", ME),
    ];

    let hb = t
        .ok(
            "PUT",
            "/v1/devices/mac/heartbeat",
            None,
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(hb["status"], "online");
    assert_eq!(hb["preference"], 0);

    // 1. Regular device token is refused with 403 forbidden.
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/admin/devices/mac/approved-update",
            Some(ME),
            Some(json!({ "said": "set preference 20", "preference": 20 })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // 2. Empty `said`, empty update (no fields), out-of-range preference, unknown role/taint,
    //    unknown field, missing `X-Board-Agent`, and nonexistent device are refused.
    for (body, expected_status, expected_code) in [
        (json!({ "said": "   ", "preference": 20 }), 400, "invalid"),
        (json!({ "said": "nothing set" }), 400, "invalid"),
        (
            json!({ "said": "too high", "preference": 1001 }),
            400,
            "invalid",
        ),
        (
            json!({ "said": "too low", "preference": -1001 }),
            400,
            "invalid",
        ),
        (
            json!({ "said": "bad role", "role": "future_plane" }),
            400,
            "invalid",
        ),
        (
            json!({
                "said": "bad taint",
                "taints": [{ "key": "weight", "value": "heavy", "effect": "future_effect" }]
            }),
            400,
            "invalid",
        ),
        (
            json!({ "said": "unknown field", "preference": 20, "extra": true }),
            400,
            "invalid",
        ),
    ] {
        let (s, v) = t
            .send(
                "POST",
                "/v1/admin/devices/mac/approved-update",
                &approver_headers,
                Some(body),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (expected_status, Some(expected_code)),
            "{v}"
        );
    }

    let (s, v) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-update",
            &[("authorization", approver_bearer.as_str())],
            Some(json!({ "said": "set preference 20", "preference": 20 })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    let (s, v) = t
        .send(
            "POST",
            "/v1/admin/devices/no-such-device/approved-update",
            &approver_headers,
            Some(json!({ "said": "update ghost", "preference": 20 })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (404, Some("not_found")),
        "{v}"
    );

    // 3. Approver token updates preference, sleepable, drain, and taints, recording an audited
    //    `device_updated` event.
    let (s, updated) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-update",
            &approver_headers,
            Some(json!({
                "said": "configure mac as spillover pref 5 and drained",
                "preference": 5,
                "sleepable": true,
                "drain": true,
                "taints": [{ "key": "weight", "value": "heavy", "effect": "prefer_no_schedule" }]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{updated}");
    assert_eq!(updated["preference"], 5);
    assert_eq!(updated["sleepable"], true);
    assert_eq!(updated["drain"], true);
    assert_eq!(updated["taints"].as_array().unwrap().len(), 1);

    // 4. Idempotent update still records an audit event with empty `fields`.
    let (s, again) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-update",
            &approver_headers,
            Some(json!({ "said": "keep pref 5", "preference": 5 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{again}");
    assert_eq!(again["preference"], 5);

    // 5. Undraining online `mac` via `approved-update` unparks tasks waiting for `mac`.
    let waiting = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "dev-update",
                "agent": ME,
                "title": "Needs undrained mac",
                "wait_for_device": "mac"
            })),
        )
        .await;
    let waiting_id = waiting["id"].as_str().unwrap().to_owned();
    assert_eq!(waiting["wait_for_device"], "mac");

    let (s, undrained) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-update",
            &approver_headers,
            Some(json!({
                "said": "undrain mac and bump preference to 20",
                "drain": false,
                "preference": 20,
                "taints": []
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{undrained}");
    assert_eq!(undrained["drain"], false);
    assert_eq!(undrained["preference"], 20);
    assert_eq!(undrained["taints"], json!([]));

    let unparked = t.get_task(&waiting_id).await;
    assert!(
        unparked.get("wait_for_device").is_none(),
        "undraining online device via approved-update must unpark waiting tasks: {unparked}"
    );

    // 6. Tailscale user session with X-Board-Agent is accepted without approver_device.
    let (s, ts_updated) = t
        .send(
            "POST",
            "/v1/admin/devices/mac/approved-update",
            &[("tailscale-user-login", USER), ("x-board-agent", ME)],
            Some(json!({ "said": "set role via tailscale", "role": "service_host" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ts_updated}");
    assert_eq!(ts_updated["role"], "service_host");

    // Verify all 4 durable `device_updated` audit events.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=200", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    let update_events: Vec<&Value> = events
        .iter()
        .filter(|e| e["type"] == "device_updated")
        .collect();
    assert_eq!(update_events.len(), 4, "{update_events:?}");

    assert_eq!(update_events[0]["actor"], ME);
    assert_eq!(update_events[0]["payload"]["device"], "mac");
    assert_eq!(
        update_events[0]["payload"]["approver_device"],
        "mac-approver"
    );
    assert_eq!(update_events[0]["payload"]["approved"], "said");
    assert_eq!(
        update_events[0]["payload"]["said"],
        "configure mac as spillover pref 5 and drained"
    );
    assert_eq!(update_events[0]["payload"]["preference"], 5);
    assert_eq!(update_events[0]["payload"]["preference_from"], 0);
    assert_eq!(update_events[0]["payload"]["sleepable"], true);
    assert_eq!(update_events[0]["payload"]["sleepable_from"], false);
    assert_eq!(update_events[0]["payload"]["drain"], true);
    assert_eq!(update_events[0]["payload"]["drain_from"], false);
    assert_eq!(
        update_events[0]["payload"]["fields"],
        json!(["taints", "preference", "drain", "sleepable"])
    );

    assert_eq!(update_events[1]["payload"]["fields"], json!([]));
    assert_eq!(update_events[1]["payload"]["preference"], 5);
    assert_eq!(update_events[1]["payload"]["preference_from"], 5);

    assert_eq!(update_events[2]["payload"]["drain"], false);
    assert_eq!(update_events[2]["payload"]["drain_from"], true);
    assert_eq!(update_events[2]["payload"]["preference"], 20);
    assert_eq!(update_events[2]["payload"]["preference_from"], 5);
    assert_eq!(
        update_events[2]["payload"]["fields"],
        json!(["taints", "preference", "drain"])
    );

    assert_eq!(
        update_events[3]["payload"]["said"],
        "set role via tailscale"
    );
    assert_eq!(update_events[3]["payload"]["role"], "service_host");
    assert_eq!(update_events[3]["payload"]["role_from"], "runner");
    assert!(update_events[3]["payload"].get("approver_device").is_none());
}

#[tokio::test]
async fn patch_clearing_wait_for_device_auto_resumes_blocked_tasks_and_preserves_other_holds() {
    const OTHER: &str = "t3:other";

    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.register(OTHER, Some(REPO), None).await;
    t.board("dev-clear", &[REPO]).await;
    let (s, _) = t
        .as_user(
            "PATCH",
            "/v1/boards/dev-clear",
            Some(json!({ "autopilot": true, "parallel_tasks": 4 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    t.as_user(
        "POST",
        "/v1/admin/devices",
        Some(json!({ "name": "laptop-pro" })),
    )
    .await;

    // 1. Owned task parked `doing -> blocked` with `wait_for_device` and an active lease:
    //    manual PATCH `{ wait_for_device: null }` (without `status`) auto-resumes to `open`,
    //    clears `owner` and `doing_since`, releases leases, and records a Trail Rule event.
    let t_from_doing = t.task(ME, "dev-clear", "Parked from doing").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_from_doing}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    let lease = t
        .ok(
            "POST",
            "/v1/leases",
            Some(ME),
            Some(json!({
                "agent": ME,
                "repo": REPO,
                "task": t_from_doing,
                "globs": ["src/doing.rs"]
            })),
        )
        .await;
    assert_eq!(lease["leases"][0]["task"], t_from_doing, "{lease}");
    let (s, parked_doing) = t
        .patch(
            ME,
            &t_from_doing,
            json!({ "status": "blocked", "wait_for_device": "laptop-pro" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{parked_doing}");
    assert_eq!(parked_doing["status"], "blocked");
    assert_eq!(parked_doing["owner"], ME);
    assert_eq!(parked_doing["wait_for_device"], "laptop-pro");

    // Another active non-owner agent cannot auto-resume someone else's owned blocked task.
    let ver = parked_doing["version"].as_i64().unwrap();
    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/tasks/{t_from_doing}"),
            Some(OTHER),
            Some(json!({
                "agent": OTHER,
                "version": ver,
                "wait_for_device": null
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");
    let still_parked = t.get_task(&t_from_doing).await;
    assert_eq!(still_parked["status"], "blocked");
    assert_eq!(still_parked["wait_for_device"], "laptop-pro");

    // Operator clears `wait_for_device` via user session (Web UI 'Clear device wait' path).
    let (s, resumed_doing) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{t_from_doing}"),
            Some(json!({ "version": ver, "wait_for_device": null })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{resumed_doing}");
    assert_eq!(resumed_doing["status"], "open");
    assert_eq!(resumed_doing["owner"], Value::Null);
    assert!(resumed_doing.get("wait_for_device").is_none());
    assert_eq!(resumed_doing["ready"], true);
    assert_eq!(resumed_doing["auto"], true);

    let active_leases = t.ok("GET", "/v1/leases", None, None).await;
    assert!(
        active_leases
            .as_array()
            .unwrap()
            .iter()
            .all(|l| l["task"] != t_from_doing),
        "resuming to open must release task leases: {active_leases}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM tasks WHERE id = '{t_from_doing}' AND doing_since IS NULL AND wait_resume_status IS NULL"
        )),
        1,
        "resuming to open must clear doing_since and wait_resume_status"
    );

    // 2. Unowned task parked `open -> blocked` with `wait_for_device`:
    //    manual PATCH `{ wait_for_device: null }` auto-resumes to `open`.
    let t_from_open = t.task(ME, "dev-clear", "Parked from open").await;
    let (s, _) = t
        .patch(
            ME,
            &t_from_open,
            json!({ "status": "blocked", "wait_for_device": "laptop-pro" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, resumed_open) = t
        .patch(ME, &t_from_open, json!({ "wait_for_device": null }))
        .await;
    assert_eq!(s.as_u16(), 200, "{resumed_open}");
    assert_eq!(resumed_open["status"], "open");
    assert_eq!(resumed_open["owner"], Value::Null);
    assert!(resumed_open.get("wait_for_device").is_none());
    assert_eq!(resumed_open["ready"], true);

    // 3. Owned task parked `review -> blocked` with `wait_for_device`:
    //    manual PATCH `{ wait_for_device: null }` auto-resumes to `review`, preserving owner
    //    and active leases.
    let t_from_review = t.task(ME, "dev-clear", "Parked from review").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_from_review}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    t.patch(ME, &t_from_review, json!({ "status": "review" }))
        .await;
    let rev_lease = t
        .ok(
            "POST",
            "/v1/leases",
            Some(ME),
            Some(json!({
                "agent": ME,
                "repo": REPO,
                "task": t_from_review,
                "globs": ["src/review.rs"]
            })),
        )
        .await;
    assert_eq!(rev_lease["leases"][0]["task"], t_from_review, "{rev_lease}");
    let (s, parked_rev) = t
        .patch(
            ME,
            &t_from_review,
            json!({ "status": "blocked", "wait_for_device": "laptop-pro" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{parked_rev}");
    assert_eq!(parked_rev["status"], "blocked");
    assert_eq!(parked_rev["owner"], ME);

    let (s, resumed_rev) = t
        .patch(ME, &t_from_review, json!({ "wait_for_device": null }))
        .await;
    assert_eq!(s.as_u16(), 200, "{resumed_rev}");
    assert_eq!(resumed_rev["status"], "review");
    assert_eq!(resumed_rev["owner"], ME);
    assert!(resumed_rev.get("wait_for_device").is_none());

    let leases_after_rev = t.ok("GET", "/v1/leases", None, None).await;
    assert!(
        leases_after_rev
            .as_array()
            .unwrap()
            .iter()
            .any(|l| l["task"] == t_from_review),
        "resuming to review must preserve leases: {leases_after_rev}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM tasks WHERE id = '{t_from_review}' AND doing_since IS NOT NULL AND wait_resume_status IS NULL"
        )),
        1,
        "resuming to review must preserve doing_since and clear wait_resume_status"
    );

    // 4. Blocked task with a remaining `blocked_reason` stays `blocked` when clearing
    //    `wait_for_device`.
    let t_with_reason = t.task(ME, "dev-clear", "Blocked with reason").await;
    t.patch(
        ME,
        &t_with_reason,
        json!({
            "status": "blocked",
            "blocked_reason": "waiting on manual signoff",
            "wait_for_device": "laptop-pro"
        }),
    )
    .await;
    let (s, after_reason) = t
        .patch(ME, &t_with_reason, json!({ "wait_for_device": null }))
        .await;
    assert_eq!(s.as_u16(), 200, "{after_reason}");
    assert_eq!(after_reason["status"], "blocked");
    assert_eq!(after_reason["blocked_reason"], "waiting on manual signoff");
    assert!(after_reason.get("wait_for_device").is_none());

    // Passing a new `blocked_reason` in the same PATCH that clears `wait_for_device` also
    // keeps the task `blocked`.
    let t_new_reason = t.task(ME, "dev-clear", "Blocked replaced by reason").await;
    t.patch(
        ME,
        &t_new_reason,
        json!({ "status": "blocked", "wait_for_device": "laptop-pro" }),
    )
    .await;
    let (s, after_new_reason) = t
        .patch(
            ME,
            &t_new_reason,
            json!({ "wait_for_device": null, "blocked_reason": "manual hold" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{after_new_reason}");
    assert_eq!(after_new_reason["status"], "blocked");
    assert_eq!(after_new_reason["blocked_reason"], "manual hold");
    assert!(after_new_reason.get("wait_for_device").is_none());

    // 5. Blocked task with an undone (or dropped) blocker stays `blocked` when clearing
    //    `wait_for_device`, whereas one whose blockers are all `done` auto-resumes.
    let undone_blocker = t.task(ME, "dev-clear", "Undone blocker").await;
    let t_with_undone = t.task(ME, "dev-clear", "Blocked by undone blocker").await;
    t.patch(
        ME,
        &t_with_undone,
        json!({
            "status": "blocked",
            "blockers": [undone_blocker],
            "wait_for_device": "laptop-pro"
        }),
    )
    .await;
    let (s, after_undone) = t
        .patch(ME, &t_with_undone, json!({ "wait_for_device": null }))
        .await;
    assert_eq!(s.as_u16(), 200, "{after_undone}");
    assert_eq!(after_undone["status"], "blocked");
    assert!(after_undone.get("wait_for_device").is_none());

    let dropped_blocker = t.task(ME, "dev-clear", "Dropped blocker").await;
    t.patch(
        ME,
        &dropped_blocker,
        json!({ "status": "dropped", "reason": "obsolete" }),
    )
    .await;
    let t_with_dropped = t.task(ME, "dev-clear", "Blocked by dropped blocker").await;
    t.patch(
        ME,
        &t_with_dropped,
        json!({
            "status": "blocked",
            "blockers": [dropped_blocker],
            "wait_for_device": "laptop-pro"
        }),
    )
    .await;
    let (s, after_dropped) = t
        .patch(ME, &t_with_dropped, json!({ "wait_for_device": null }))
        .await;
    assert_eq!(s.as_u16(), 200, "{after_dropped}");
    assert_eq!(after_dropped["status"], "blocked");
    assert!(after_dropped.get("wait_for_device").is_none());

    let done_blocker = t.task(ME, "dev-clear", "Done blocker").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{done_blocker}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    let done_ver = t.get_task(&done_blocker).await["version"].as_i64().unwrap();
    t.ok(
        "POST",
        &format!("/v1/tasks/{done_blocker}/done"),
        Some(ME),
        Some(json!({
            "agent": ME,
            "version": done_ver,
            "evidence": [{ "kind": "check", "value": "cargo test", "exit_code": 0 }]
        })),
    )
    .await;
    let t_with_done = t
        .task(ME, "dev-clear", "Blocked only by done blocker")
        .await;
    t.patch(
        ME,
        &t_with_done,
        json!({
            "status": "blocked",
            "blockers": [done_blocker],
            "wait_for_device": "laptop-pro"
        }),
    )
    .await;
    let (s, after_done) = t
        .patch(ME, &t_with_done, json!({ "wait_for_device": null }))
        .await;
    assert_eq!(s.as_u16(), 200, "{after_done}");
    assert_eq!(after_done["status"], "open");
    assert!(after_done.get("wait_for_device").is_none());

    // 6. Blocked task with an open `ask_user` stays `blocked` when clearing `wait_for_device`
    //    and records `waiting on ask #<id>` as `blocked_reason`.
    let t_with_ask = t.task(ME, "dev-clear", "Blocked by open ask").await;
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(ME),
            Some(json!({
                "board": "dev-clear",
                "task": t_with_ask,
                "agent": ME,
                "kind": "decision",
                "question": "Proceed without laptop?",
                "options": ["Yes", "No"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    t.patch(
        ME,
        &t_with_ask,
        json!({ "status": "blocked", "wait_for_device": "laptop-pro" }),
    )
    .await;
    let (s, after_ask) = t
        .patch(ME, &t_with_ask, json!({ "wait_for_device": null }))
        .await;
    assert_eq!(s.as_u16(), 200, "{after_ask}");
    assert_eq!(after_ask["status"], "blocked");
    assert_eq!(
        after_ask["blocked_reason"],
        format!("waiting on ask #{ask_id}")
    );
    assert!(after_ask.get("wait_for_device").is_none());

    // 7. Explicitly sending `status: "blocked"` with `wait_for_device: null` and no remaining
    //    reason or blocker is still refused with 400 invalid.
    let t_explicit = t.task(ME, "dev-clear", "Explicit blocked").await;
    let (s, parked_explicit) = t
        .patch(
            ME,
            &t_explicit,
            json!({ "status": "blocked", "wait_for_device": "laptop-pro" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{parked_explicit}");
    let exp_ver = parked_explicit["version"].as_i64().unwrap();
    let (code, err, v) = t
        .fail(
            "PATCH",
            &format!("/v1/tasks/{t_explicit}"),
            Some(ME),
            Some(json!({
                "agent": ME,
                "version": exp_ver,
                "status": "blocked",
                "wait_for_device": null
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");

    // Verify Trail Rule `task_updated` events for auto-resumed tasks and open-ask hold.
    let events = t
        .ok(
            "GET",
            "/v1/events?board=dev-clear&since=0&limit=200",
            None,
            None,
        )
        .await["events"]
        .as_array()
        .unwrap()
        .clone();

    let doing_ev = events
        .iter()
        .find(|e| {
            e["type"] == "task_updated" && e["task"] == t_from_doing && e["payload"]["to"] == "open"
        })
        .expect("Trail Rule task_updated event for doing->blocked->open auto-resume");
    assert_eq!(doing_ev["actor"], "user");
    assert_eq!(doing_ev["payload"]["from"], "blocked");
    assert_eq!(doing_ev["payload"]["to"], "open");
    assert_eq!(doing_ev["payload"]["wait_for_device"], Value::Null);
    assert_eq!(
        doing_ev["payload"]["previous_wait_for_device"],
        "laptop-pro"
    );
    assert_eq!(doing_ev["payload"]["cause"], "wait_for_device_cleared");
    let doing_fields: Vec<&str> = doing_ev["payload"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(doing_fields.contains(&"status"), "{doing_ev}");
    assert!(doing_fields.contains(&"owner"), "{doing_ev}");
    assert!(doing_fields.contains(&"wait_for_device"), "{doing_ev}");

    let rev_ev = events
        .iter()
        .find(|e| {
            e["type"] == "task_updated"
                && e["task"] == t_from_review
                && e["payload"]["from"] == "blocked"
                && e["payload"]["to"] == "review"
        })
        .expect("Trail Rule task_updated event for review->blocked->review auto-resume");
    assert_eq!(rev_ev["payload"]["wait_for_device"], Value::Null);
    assert_eq!(rev_ev["payload"]["previous_wait_for_device"], "laptop-pro");
    assert_eq!(rev_ev["payload"]["cause"], "wait_for_device_cleared");
    let rev_fields: Vec<&str> = rev_ev["payload"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(rev_fields.contains(&"status"), "{rev_ev}");
    assert!(rev_fields.contains(&"wait_for_device"), "{rev_ev}");

    let ask_ev = events
        .iter()
        .find(|e| {
            e["type"] == "task_updated"
                && e["task"] == t_with_ask
                && e["payload"]["open_ask"] == ask_id
        })
        .expect("Trail Rule task_updated event for open-ask hold on wait_for_device clear");
    assert_eq!(ask_ev["payload"]["wait_for_device"], Value::Null);
    assert_eq!(ask_ev["payload"]["previous_wait_for_device"], "laptop-pro");
    assert_eq!(
        ask_ev["payload"]["blocked_reason"],
        format!("waiting on ask #{ask_id}")
    );
}

#[tokio::test]
async fn heartbeat_persists_device_memory_snapshot_and_validates_bounds() {
    let t = T::new();
    let (_, dev) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "laptop-air" })),
        )
        .await;
    let tok = dev["token"].as_str().unwrap().to_owned();
    let bearer = format!("Bearer {tok}");

    // 1. Valid macOS memory snapshot persists and appears on GET /v1/devices.
    let (s, hb_resp) = t
        .send(
            "PUT",
            "/v1/devices/laptop-air/heartbeat",
            &[("authorization", bearer.as_str())],
            Some(json!({
                "os": "macos",
                "arch": "arm64",
                "capacity": { "weight_units": 8, "mem_gib": 16, "cpu_cores": 8 },
                "free_units": 4,
                "memory": {
                    "total_gib": 16.0,
                    "avail_gib": 5.25,
                    "free_pct": 42.0,
                    "pressure_level": 1,
                    "swap_used_gib": 0.5,
                    "gate_tripped": false,
                    "startup_reserved_gib": 2.0
                }
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{hb_resp}");
    assert_eq!(hb_resp["memory"]["total_gib"], 16.0);
    assert_eq!(hb_resp["memory"]["avail_gib"], 5.25);
    assert_eq!(hb_resp["memory"]["free_pct"], 42.0);
    assert_eq!(hb_resp["memory"]["pressure_level"], 1);
    assert_eq!(hb_resp["memory"]["swap_used_gib"], 0.5);
    assert_eq!(hb_resp["memory"]["gate_tripped"], false);
    assert_eq!(hb_resp["memory"]["startup_reserved_gib"], 2.0);

    let (s, list) = t.as_user("GET", "/v1/devices", None).await;
    assert_eq!(s.as_u16(), 200, "{list}");
    let listed = list
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["name"] == "laptop-air")
        .expect("laptop-air in GET /v1/devices");
    assert_eq!(listed["memory"]["avail_gib"], 5.25);
    assert_eq!(listed["memory"]["startup_reserved_gib"], 2.0);

    // 2. Heartbeat without `memory` clears stored snapshot so downgraded clients do not keep
    //    stale gate_tripped=true state.
    let (s, cleared) = t
        .send(
            "PUT",
            "/v1/devices/laptop-air/heartbeat",
            &[("authorization", bearer.as_str())],
            Some(json!({ "os": "macos", "free_units": 4 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{cleared}");
    assert!(cleared.get("memory").is_none(), "{cleared}");

    // 3. Out-of-range memory metrics fail boundary validation with 400 invalid + next hint.
    for bad in [
        json!({ "memory": { "avail_gib": -1.0 } }),
        json!({ "memory": { "free_pct": 105.0 } }),
        json!({ "memory": { "psi_some_avg10": -0.5 } }),
        json!({ "memory": { "pressure_level": 99 } }),
    ] {
        let (s, err) = t
            .send(
                "PUT",
                "/v1/devices/laptop-air/heartbeat",
                &[("authorization", bearer.as_str())],
                Some(bad),
            )
            .await;
        assert_eq!(s.as_u16(), 400, "{err}");
        assert_eq!(err["code"], "invalid", "{err}");
        assert!(
            err["next"].as_str().is_some_and(|n| !n.is_empty()),
            "validation error must include actionable next hint: {err}"
        );
    }
}

#[tokio::test]
async fn revoking_device_releases_file_leases_and_unlocks_tasks_for_immediate_take() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("rev-board", &[REPO]).await;
    t.set_parallel_tasks("rev-board", 6).await;

    // Create a second device (`laptop`) and authenticate as it.
    let created = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "laptop" })),
        )
        .await
        .1;
    let laptop_tok = created["token"].as_str().unwrap().to_owned();
    let laptop_auth = format!("Bearer {laptop_tok}");

    let lap_worker = "t3:lap-worker";
    let lap_paused = "t3:lap-paused";
    let lap_managed = "acp:lap-managed";
    let mac_taker = "t3:mac-taker";
    let mac_managed = "acp:mac-managed";
    t.register(mac_taker, Some(REPO), None).await;
    t.register(mac_managed, Some(REPO), None).await;

    for (agent, runtime) in [
        (lap_worker, "claude"),
        (lap_paused, "claude"),
        (lap_managed, "acp"),
    ] {
        let (s, v) = t
            .send(
                "POST",
                "/v1/agents",
                &[
                    ("authorization", laptop_auth.as_str()),
                    ("x-board-agent", agent),
                ],
                Some(json!({
                    "id": agent,
                    "runtime": runtime,
                    "device": "laptop",
                    "repo": REPO
                })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{agent}: {v}");
    }

    // Create four tasks on `rev-board`:
    // - t1: doing by `lap_worker` (with a file lease)
    // - t2: doing by `lap_paused` (paused with a future `paused_until`)
    // - t3: doing by `lap_managed` with an active managed worker run + conflict lock
    // - t4: open with `owner = lap_worker` (to verify `ready` flips true via `live_sql`)
    let t1 = t.task(ME, "rev-board", "Active laptop worker task").await;
    let t2 = t.task(ME, "rev-board", "Quota-paused laptop task").await;
    let t3 = t.task(ME, "rev-board", "Managed worker laptop task").await;
    let t4 = t.task(ME, "rev-board", "Open task owned by laptop").await;

    for (agent, task_id) in [(lap_worker, &t1), (lap_paused, &t2), (lap_managed, &t3)] {
        let (s, v) = t
            .send(
                "POST",
                &format!("/v1/tasks/{task_id}/claim"),
                &[
                    ("authorization", laptop_auth.as_str()),
                    ("x-board-agent", agent),
                ],
                Some(json!({ "agent": agent })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{task_id}: {v}");
    }
    // Assign ownership on open task t4 to verify `live_sql` parity for `ready=true`.
    t.exec(&format!(
        "UPDATE tasks SET owner = '{lap_worker}' WHERE id = '{t4}'"
    ));

    // `lap_worker` acquires a file lease on `src/main.rs`.
    let (s, lease_resp) = t
        .send(
            "POST",
            "/v1/leases",
            &[
                ("authorization", laptop_auth.as_str()),
                ("x-board-agent", lap_worker),
            ],
            Some(json!({
                "agent": lap_worker,
                "repo": REPO,
                "globs": ["src/main.rs"],
                "task": t1
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{lease_resp}");

    // `lap_paused` pauses with a future usage-limit reset (+2h).
    let reset_at = (t.state.now() + TimeDelta::hours(2)).to_rfc3339();
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/agents/{}/state", lap_paused.replace(':', "%3A")),
            &[
                ("authorization", laptop_auth.as_str()),
                ("x-board-agent", lap_paused),
            ],
            Some(json!({ "state": "paused", "paused_until": reset_at })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // Start an active managed worker run on `laptop` for `t3` holding a conflict lock.
    let (s, managed_run) = t
        .send(
            "POST",
            "/v1/runs",
            &[
                ("authorization", laptop_auth.as_str()),
                ("x-board-agent", "dispatch:laptop"),
            ],
            Some(json!({
                "origin": "managed",
                "kind": "worker",
                "board": "rev-board",
                "task_id": t3,
                "agent_id": lap_managed,
                "device": "laptop",
                "runner": "acp",
                "state": "running",
                "conflict_keys": [{ "key": "repo:lock:t3", "max": 1 }]
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{managed_run}");
    let managed_run_id = managed_run["id"].as_str().unwrap().to_owned();

    // Also start an active managed worker run on `mac` for `mac_managed` so we verify
    // even a managed worker (not using interactive recovery) can take after revoke.
    let mac_dummy = t.task(ME, "rev-board", "Mac managed dummy").await;
    let (s, _) = t
        .call(
            "POST",
            "/v1/runs",
            Some("dispatch:mac"),
            Some(json!({
                "origin": "managed",
                "kind": "worker",
                "board": "rev-board",
                "task_id": mac_dummy,
                "agent_id": mac_managed,
                "device": "mac",
                "runner": "acp",
                "state": "running"
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    // Before revoke: lease is live, owner_stale is false, t4 is not ready, take is refused.
    let leases = t
        .ok("GET", &format!("/v1/leases?repo={REPO}"), None, None)
        .await;
    assert_eq!(leases.as_array().unwrap().len(), 1, "{leases}");
    assert_eq!(t.get_task(&t1).await["owner_stale"], false);
    assert_eq!(t.get_task(&t2).await["owner_stale"], false);
    assert_eq!(t.get_task(&t3).await["owner_stale"], false);
    assert_eq!(t.get_task(&t4).await["ready"], false);
    for (taker, tid) in [(mac_taker, &t1), (mac_managed, &t1), (mac_taker, &t3)] {
        let (code, err, v) = t
            .fail(
                "POST",
                &format!("/v1/tasks/{tid}/take"),
                Some(taker),
                Some(json!({ "agent": taker })),
            )
            .await;
        assert_eq!((code, err.as_str()), (409, "claim_refused"), "{tid}: {v}");
    }

    // Revoke `laptop`.
    let (s, _) = t.as_user("DELETE", "/v1/admin/devices/laptop", None).await;
    assert_eq!(s.as_u16(), 204);

    // 1. Revoked token immediately gets 401.
    let (s, v) = t
        .send(
            "GET",
            "/v1/boards",
            &[("authorization", laptop_auth.as_str())],
            None,
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (401, Some("unauthorized"))
    );

    // 2. File leases are gone immediately.
    let leases = t
        .ok("GET", &format!("/v1/leases?repo={REPO}"), None, None)
        .await;
    assert_eq!(
        leases,
        json!([]),
        "revoked device's file leases must be gone"
    );

    // 3. Managed run is orphaned immediately (releasing its conflict locks).
    let run_after = t
        .ok("GET", &format!("/v1/runs/{managed_run_id}"), None, None)
        .await;
    assert_eq!(run_after["state"], "orphaned", "{run_after}");
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM conflict_locks WHERE run_id = '{managed_run_id}'"
        )),
        0
    );

    // 4. Tasks immediately show owner_stale=true and open task becomes ready=true.
    assert_eq!(t.get_task(&t1).await["owner_stale"], true);
    assert_eq!(t.get_task(&t2).await["owner_stale"], true);
    assert_eq!(t.get_task(&t3).await["owner_stale"], true);
    assert_eq!(t.get_task(&t4).await["owner_stale"], true);
    assert_eq!(t.get_task(&t4).await["ready"], true);
    let ready_list = t
        .ok("GET", "/v1/tasks?board=rev-board&ready=true", None, None)
        .await;
    assert!(
        ready_list
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == t4),
        "live_sql must match owner_stale for open task on revoked device: {ready_list}"
    );

    // 5. Even if `laptop` is recreated later, the old ended agent stays stale until re-registered.
    t.advance(TimeDelta::seconds(5));
    let (s, _) = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "laptop" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    assert_eq!(t.get_task(&t1).await["owner_stale"], true);

    // 6. Another agent — both interactive AND managed — takes the tasks at once.
    let taken1 = t
        .ok(
            "POST",
            &format!("/v1/tasks/{t1}/take"),
            Some(mac_managed),
            Some(json!({ "agent": mac_managed })),
        )
        .await;
    assert_eq!(taken1["owner"], mac_managed);
    assert_eq!(taken1["status"], "doing");

    for (taker, tid) in [(mac_taker, &t2), (ME, &t3)] {
        let taken = t
            .ok(
                "POST",
                &format!("/v1/tasks/{tid}/take"),
                Some(taker),
                Some(json!({ "agent": taker })),
            )
            .await;
        assert_eq!(taken["owner"], taker);
        assert_eq!(taken["status"], "doing");
    }

    // 7. Trail Rule: durable audit events recorded for lease release, run orphan, and revoke.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=200", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        events
            .iter()
            .any(|e| e["type"] == "lease_released" && e["actor"] == lap_worker),
        "lease_released event expected"
    );
    assert!(
        events.iter().any(|e| {
            e["type"] == "run_orphaned"
                && e["payload"]["run_id"] == managed_run_id
                && e["payload"]["cause"] == "device_revoked"
        }),
        "run_orphaned event expected"
    );
    let revoke_ev = events
        .iter()
        .find(|e| {
            e["type"] == "device_updated"
                && e["payload"]["device"] == "laptop"
                && e["payload"]["fields"] == json!(["revoked_at"])
        })
        .expect("device_updated revoke audit event expected");
    assert_eq!(revoke_ev["payload"]["ended_agents"], 3);
    assert_eq!(revoke_ev["payload"]["released_leases"], 1);
    assert!(
        revoke_ev["payload"]["orphaned_runs"].as_u64().unwrap() >= 1,
        "{revoke_ev}"
    );
}

#[tokio::test]
async fn revoking_device_releases_coordinator_lease_ends_agents_and_ends_judges() {
    let t = T::new();
    let created = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "laptop" })),
        )
        .await
        .1;
    let laptop_tok = created["token"].as_str().unwrap().to_owned();
    let laptop_auth = format!("Bearer {laptop_tok}");

    let lap_coord = "t3:lap-coord";
    let lap_judge = "t3:lap-judge";
    let lap_pre_judge = "acp:lap-pre-judge";
    let mac_coord = "t3:mac-coord";

    t.register(mac_coord, Some(REPO), None).await;
    for agent in [lap_coord, lap_judge] {
        let (s, v) = t
            .send(
                "POST",
                "/v1/agents",
                &[
                    ("authorization", laptop_auth.as_str()),
                    ("x-board-agent", agent),
                ],
                Some(json!({
                    "id": agent,
                    "runtime": "claude",
                    "device": "laptop",
                    "repo": REPO
                })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{agent}: {v}");
    }

    // Two autopilot boards: `auto-b` coordinated by `laptop`, `other-b` coordinated by `mac`.
    for slug in ["auto-b", "other-b"] {
        t.board(slug, &[REPO]).await;
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/boards/{slug}"),
                Some(json!({ "autopilot": true, "home_devices": ["laptop", "mac"] })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{slug}: {v}");
    }

    // `laptop` claims `auto-b`'s coordinator lease and registers two judges (one registered
    // agent on `laptop`, one pre-registered agent not yet in `agents`).
    let (s, b) = t
        .send(
            "POST",
            "/v1/boards/auto-b/coordinator",
            &[
                ("authorization", laptop_auth.as_str()),
                ("x-board-agent", lap_coord),
            ],
            Some(json!({ "device": "laptop", "agent": lap_coord })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{b}");
    assert_eq!(b["coordinator"], lap_coord);
    assert_eq!(
        t.strings("SELECT coordinator_device FROM boards WHERE slug = 'auto-b'"),
        ["laptop"]
    );

    for judge_id in [lap_judge, lap_pre_judge] {
        let (s, j) = t
            .send(
                "POST",
                "/v1/boards/auto-b/judges",
                &[
                    ("authorization", laptop_auth.as_str()),
                    ("x-board-agent", lap_coord),
                ],
                Some(json!({ "agent": judge_id, "kind": "verdict" })),
            )
            .await;
        assert_eq!(s.as_u16(), 200, "{judge_id}: {j}");
    }

    // `mac` claims `other-b`'s coordinator lease and holds a file lease (must survive revoke).
    let (s, ob) = t
        .call(
            "POST",
            "/v1/boards/other-b/coordinator",
            Some(mac_coord),
            Some(json!({ "device": "mac", "agent": mac_coord })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ob}");
    t.ok(
        "POST",
        "/v1/leases",
        Some(mac_coord),
        Some(json!({
            "agent": mac_coord,
            "repo": REPO,
            "globs": ["src/keep.rs"]
        })),
    )
    .await;

    // Before revoke: `mac` cannot claim `auto-b`'s coordinator lease, and judges are live.
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/boards/auto-b/coordinator",
            Some(mac_coord),
            Some(json!({ "device": "mac", "agent": mac_coord })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    let judges = t.ok("GET", "/v1/boards/auto-b/judges", None, None).await;
    assert_eq!(judges.as_array().unwrap().len(), 2, "{judges}");

    // Revoke `laptop`.
    let (s, _) = t.as_user("DELETE", "/v1/admin/devices/laptop", None).await;
    assert_eq!(s.as_u16(), 204);

    // 1. Coordinator lease on `auto-b` is released immediately.
    let board_after = t.ok("GET", "/v1/boards/auto-b", None, None).await;
    assert_eq!(board_after["coordinator"], Value::Null, "{board_after}");
    assert_eq!(
        t.count(
            "SELECT COUNT(*) FROM boards WHERE slug = 'auto-b' \
             AND (coordinator IS NOT NULL OR coordinator_device IS NOT NULL \
                  OR coordinator_expires_at IS NOT NULL)"
        ),
        0
    );

    // 2. Judges on `auto-b` are ended immediately (even pre-registered ones).
    let judges_after = t.ok("GET", "/v1/boards/auto-b/judges", None, None).await;
    assert_eq!(judges_after, json!([]), "{judges_after}");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM judges WHERE board = 'auto-b' AND ended_at IS NULL"),
        0
    );

    // 3. `laptop`'s agents show `ended` immediately; `mac`'s agent stays `running`.
    let agents = t.ok("GET", "/v1/agents", None, None).await;
    let state_of = |id: &str| {
        agents
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"] == id)
            .unwrap()["state"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(state_of(lap_coord), "ended");
    assert_eq!(state_of(lap_judge), "ended");
    assert_eq!(state_of(mac_coord), "running");

    // 4. `mac` can claim `auto-b`'s coordinator lease right away.
    let (s, claimed) = t
        .call(
            "POST",
            "/v1/boards/auto-b/coordinator",
            Some(mac_coord),
            Some(json!({ "device": "mac", "agent": mac_coord })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{claimed}");
    assert_eq!(claimed["coordinator"], mac_coord);
    assert_eq!(
        t.strings("SELECT coordinator_device FROM boards WHERE slug = 'auto-b'"),
        ["mac"]
    );

    // 5. Unrelated device `mac`'s coordinator lease and file lease are untouched.
    let other_after = t.ok("GET", "/v1/boards/other-b", None, None).await;
    assert_eq!(other_after["coordinator"], mac_coord);
    assert_eq!(
        t.strings("SELECT coordinator_device FROM boards WHERE slug = 'other-b'"),
        ["mac"]
    );
    let mac_leases = t
        .ok("GET", &format!("/v1/leases?repo={REPO}"), None, None)
        .await;
    assert_eq!(mac_leases.as_array().unwrap().len(), 1, "{mac_leases}");

    // 6. Trail Rule: `board_updated` and `agent_state_changed` events record `device_revoked`.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=200", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();
    assert!(
        events.iter().any(|e| {
            e["type"] == "board_updated"
                && e["board"] == "auto-b"
                && e["payload"]["fields"] == json!(["coordinator"])
                && e["payload"]["coordinator"] == Value::Null
                && e["payload"]["device"] == "laptop"
                && e["payload"]["cause"] == "device_revoked"
        }),
        "board_updated release event expected"
    );
    for agent in [lap_coord, lap_judge] {
        assert!(
            events.iter().any(|e| {
                e["type"] == "agent_state_changed"
                    && e["actor"] == agent
                    && e["payload"]["to"] == "ended"
                    && e["payload"]["cause"] == "device_revoked"
                    && e["payload"]["device"] == "laptop"
            }),
            "agent_state_changed event expected for {agent}"
        );
    }
}

#[tokio::test]
async fn revoking_device_clears_wait_for_device_and_parks_waiting_tasks_as_blocked() {
    let t = T::new();
    t.register(ME, Some(REPO), None).await;
    t.board("rev-wait", &[REPO]).await;

    for dev in ["old-mac", "keep-mac"] {
        let (s, v) = t
            .as_user("POST", "/v1/admin/devices", Some(json!({ "name": dev })))
            .await;
        assert_eq!(s.as_u16(), 200, "{dev}: {v}");
    }

    // 1. Open auto=true task waiting on `old-mac`.
    let t_open_auto = t
        .task_with(
            ME,
            json!({
                "board": "rev-wait",
                "title": "Open auto task waiting on old-mac",
                "auto": true,
                "wait_for_device": "old-mac",
            }),
        )
        .await;

    // 2. Open auto=false task waiting on `old-mac`.
    let t_open_manual = t
        .task_with(
            ME,
            json!({
                "board": "rev-wait",
                "title": "Open manual task waiting on old-mac",
                "auto": false,
                "wait_for_device": "old-mac",
            }),
        )
        .await;

    // 3. Blocked task without `blocked_reason` and without open ask, waiting on `old-mac` (auto=true).
    let t_blocked_plain = t
        .task_with(
            ME,
            json!({
                "board": "rev-wait",
                "title": "Blocked plain waiting on old-mac",
                "auto": true,
            }),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_blocked_plain}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    let (s, v) = t
        .patch(
            ME,
            &t_blocked_plain,
            json!({ "status": "blocked", "wait_for_device": "old-mac" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // 4. Blocked task WITH existing `blocked_reason`, waiting on `old-mac` (auto=false).
    let t_blocked_reason = t
        .task_with(
            ME,
            json!({
                "board": "rev-wait",
                "title": "Blocked with reason waiting on old-mac",
                "auto": false,
            }),
        )
        .await;
    let (s, v) = t
        .patch(
            ME,
            &t_blocked_reason,
            json!({
                "status": "blocked",
                "blocked_reason": "awaiting hardware cable",
                "wait_for_device": "old-mac",
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // 5. Blocked task WITH an open ask and NO `blocked_reason`, waiting on `old-mac` (auto=true).
    let t_blocked_ask = t
        .task_with(
            ME,
            json!({
                "board": "rev-wait",
                "title": "Blocked with open ask waiting on old-mac",
                "auto": true,
            }),
        )
        .await;
    let ask_no_reason = t
        .ok(
            "POST",
            "/v1/asks",
            Some(ME),
            Some(json!({
                "board": "rev-wait",
                "task": t_blocked_ask,
                "agent": ME,
                "kind": "decision",
                "question": "Reassign to linux runner?",
                "options": ["Yes", "Drop"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, v) = t
        .patch(
            ME,
            &t_blocked_ask,
            json!({ "status": "blocked", "wait_for_device": "old-mac" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // 6. Blocked task WITH BOTH an open ask and an existing `blocked_reason`, waiting on `old-mac` (auto=false).
    let t_blocked_ask_reason = t
        .task_with(
            ME,
            json!({
                "board": "rev-wait",
                "title": "Blocked with ask and reason waiting on old-mac",
                "auto": false,
            }),
        )
        .await;
    let ask_with_reason = t
        .ok(
            "POST",
            "/v1/asks",
            Some(ME),
            Some(json!({
                "board": "rev-wait",
                "task": t_blocked_ask_reason,
                "agent": ME,
                "kind": "decision",
                "question": "Keep waiting?",
                "options": ["Yes", "No"]
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, v) = t
        .patch(
            ME,
            &t_blocked_ask_reason,
            json!({
                "status": "blocked",
                "blocked_reason": "needs manual verification",
                "wait_for_device": "old-mac",
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    // 7. Review task owned by `ME` (on `mac`), holding a file lease and a waiting merge run,
    //    waiting on `old-mac` (auto=true).
    let t_review = t
        .task_with(
            ME,
            json!({
                "board": "rev-wait",
                "title": "Review waiting on old-mac",
                "auto": true,
            }),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_review}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/leases",
        Some(ME),
        Some(json!({
            "agent": ME,
            "repo": REPO,
            "globs": ["src/review_wait.rs"],
            "task": t_review
        })),
    )
    .await;
    let (s, v) = t
        .patch(
            ME,
            &t_review,
            json!({ "status": "review", "wait_for_device": "old-mac" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (s, merge_run) = t
        .call(
            "POST",
            "/v1/runs",
            Some("dispatch:mac"),
            Some(json!({
                "origin": "managed",
                "kind": "merge",
                "board": "rev-wait",
                "task_id": t_review,
                "device": "mac",
                "runner": "deterministic",
                "state": "running"
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{merge_run}");
    let merge_run_id = merge_run["id"].as_str().unwrap().to_owned();
    let (s, merge_waiting) = t
        .call(
            "PATCH",
            &format!("/v1/runs/{merge_run_id}"),
            Some("dispatch:mac"),
            Some(json!({ "state": "waiting_external", "reason": "awaiting CI" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{merge_waiting}");

    // 8. Closed tasks (`done` and `dropped`) — even with legacy/forced `wait_for_device` rows
    //    in SQL — plus a task waiting on an unrelated active device `keep-mac`.
    let t_done = t.task(ME, "rev-wait", "Done task").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{t_done}/claim"),
        Some(ME),
        Some(json!({ "agent": ME })),
    )
    .await;
    let (s, v) = t.done(ME, &t_done, super::check(0)).await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.exec(&format!(
        "UPDATE tasks SET wait_for_device = 'old-mac' WHERE id = '{t_done}'"
    ));
    let done_ver_before = t.get_task(&t_done).await["version"].as_i64().unwrap();

    let t_dropped = t.task(ME, "rev-wait", "Dropped task").await;
    let (s, v) = t
        .patch(
            ME,
            &t_dropped,
            json!({ "status": "dropped", "reason": "not needed" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.exec(&format!(
        "UPDATE tasks SET wait_for_device = 'old-mac' WHERE id = '{t_dropped}'"
    ));
    let dropped_ver_before = t.get_task(&t_dropped).await["version"].as_i64().unwrap();

    let t_other_dev = t
        .task_with(
            ME,
            json!({
                "board": "rev-wait",
                "title": "Waiting on keep-mac",
                "wait_for_device": "keep-mac",
            }),
        )
        .await;

    // Pre-revoke sanity: open task fails `claim` with wait_for_device refusal, and board
    // blocked count is 4 (only the 4 already-blocked tasks, not open/review).
    let (code, err, v) = t
        .fail(
            "POST",
            &format!("/v1/tasks/{t_open_auto}/claim"),
            Some(ME),
            Some(json!({ "agent": ME })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid_transition"), "{v}");
    assert!(v["message"].as_str().unwrap().contains("old-mac"), "{v}");
    let board_before = t.ok("GET", "/v1/boards/rev-wait", None, None).await;
    assert_eq!(board_before["counts"]["blocked"], 4, "{board_before}");

    // Record pre-revoke versions and advance clock so `updated_at` bumps visibly.
    let expected_reason = "waited on device old-mac, which was revoked";
    let affected_ids = [
        t_open_auto.as_str(),
        t_open_manual.as_str(),
        t_blocked_plain.as_str(),
        t_blocked_reason.as_str(),
        t_blocked_ask.as_str(),
        t_blocked_ask_reason.as_str(),
        t_review.as_str(),
    ];
    let versions_before: Vec<i64> = {
        let mut vs = Vec::new();
        for tid in affected_ids {
            vs.push(t.get_task(tid).await["version"].as_i64().unwrap());
        }
        vs
    };
    t.advance(TimeDelta::seconds(30));

    // Revoke `old-mac`.
    let (s, _) = t.as_user("DELETE", "/v1/admin/devices/old-mac", None).await;
    assert_eq!(s.as_u16(), 204);

    // Every affected non-closed task is now `blocked` with cleared `wait_for_device`,
    // `wait_resume_status`, `ready_at`, and `doing_since`, bumped `version`, and expected
    // `blocked_reason` and `auto`.
    let expected_states = [
        (&t_open_auto, expected_reason, true),
        (&t_open_manual, expected_reason, false),
        (&t_blocked_plain, expected_reason, true),
        (&t_blocked_reason, "awaiting hardware cable", false),
        (&t_blocked_ask, expected_reason, true),
        (&t_blocked_ask_reason, "needs manual verification", false),
        (&t_review, expected_reason, true),
    ];
    for ((tid, want_reason, want_auto), prev_ver) in
        expected_states.iter().zip(versions_before.iter())
    {
        let after = t.get_task(tid).await;
        assert_eq!(after["status"], "blocked", "{tid}: {after}");
        assert!(after.get("wait_for_device").is_none(), "{tid}: {after}");
        assert_eq!(after["blocked_reason"], *want_reason, "{tid}: {after}");
        assert_eq!(after["auto"], *want_auto, "{tid}: {after}");
        assert_eq!(after["ready"], false, "{tid}: {after}");
        assert_eq!(
            after["version"].as_i64().unwrap(),
            prev_ver + 1,
            "{tid}: version must bump"
        );
        assert_eq!(
            t.count(&format!(
                "SELECT COUNT(*) FROM tasks WHERE id = '{tid}' \
                 AND wait_for_device IS NULL AND wait_resume_status IS NULL \
                 AND ready_at IS NULL AND doing_since IS NULL"
            )),
            1,
            "{tid}: wait_for_device, wait_resume_status, ready_at, doing_since must all be NULL"
        );
    }

    // Open asks on blocked tasks are preserved untouched.
    let asks = t
        .ok("GET", "/v1/asks?board=rev-wait&status=open", None, None)
        .await;
    let open_ask_ids: Vec<i64> = asks
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|a| a["id"].as_i64())
        .collect();
    assert!(
        open_ask_ids.contains(&ask_no_reason) && open_ask_ids.contains(&ask_with_reason),
        "open asks must be preserved across device revoke: {asks}"
    );

    // Task file lease on `t_review` was released and its waiting merge run was cancelled.
    let leases = t
        .ok("GET", &format!("/v1/leases?repo={REPO}"), None, None)
        .await;
    assert_eq!(leases, json!([]), "waiting task lease must be released");
    let merge_after = t
        .ok("GET", &format!("/v1/runs/{merge_run_id}"), None, None)
        .await;
    assert_eq!(
        merge_after["state"], "cancelled",
        "waiting merge run on review->blocked task must be cancelled: {merge_after}"
    );

    // Closed tasks and tasks waiting on `keep-mac` are untouched.
    let done_after = t.get_task(&t_done).await;
    assert_eq!(done_after["status"], "done", "{done_after}");
    assert_eq!(done_after["version"].as_i64().unwrap(), done_ver_before);
    assert_eq!(done_after["wait_for_device"], "old-mac");

    let dropped_after = t.get_task(&t_dropped).await;
    assert_eq!(dropped_after["status"], "dropped", "{dropped_after}");
    assert_eq!(
        dropped_after["version"].as_i64().unwrap(),
        dropped_ver_before
    );
    assert_eq!(dropped_after["wait_for_device"], "old-mac");

    let other_after = t.get_task(&t_other_dev).await;
    assert_eq!(other_after["status"], "open", "{other_after}");
    assert_eq!(other_after["wait_for_device"], "keep-mac", "{other_after}");

    // Board blocked count now includes all 7 parked waiting tasks.
    let board_after = t.ok("GET", "/v1/boards/rev-wait", None, None).await;
    assert_eq!(board_after["counts"]["blocked"], 7, "{board_after}");

    // Trail Rule events: durable `task_updated` for every affected task (none for closed/other)
    // and `device_updated` recording `blocked_waiting_tasks = 7` and `released_leases = 1`.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=200", None, None)
        .await["events"]
        .as_array()
        .unwrap()
        .clone();

    let revoke_ev = events
        .iter()
        .find(|e| {
            e["type"] == "device_updated"
                && e["payload"]["device"] == "old-mac"
                && e["payload"]["fields"] == json!(["revoked_at"])
        })
        .expect("device_updated revoke event expected");
    assert_eq!(revoke_ev["payload"]["blocked_waiting_tasks"], 7);
    assert_eq!(revoke_ev["payload"]["released_leases"], 1);

    let find_revoke_task_ev = |tid: &str| {
        events
            .iter()
            .find(|e| {
                e["type"] == "task_updated"
                    && e["task"] == tid
                    && e["payload"]["cause"] == "device_revoked"
            })
            .unwrap_or_else(|| panic!("missing device_revoked task_updated for {tid}"))
    };

    for (tid, want_from, want_reason_in_payload) in [
        (&t_open_auto, Some("open"), Some(expected_reason)),
        (&t_open_manual, Some("open"), Some(expected_reason)),
        (&t_blocked_plain, None, Some(expected_reason)),
        (&t_blocked_reason, None, None),
        (&t_blocked_ask, None, Some(expected_reason)),
        (&t_blocked_ask_reason, None, None),
        (&t_review, Some("review"), Some(expected_reason)),
    ] {
        let ev = find_revoke_task_ev(tid);
        assert_eq!(ev["payload"]["wait_for_device"], Value::Null, "{tid}: {ev}");
        assert_eq!(
            ev["payload"]["previous_wait_for_device"], "old-mac",
            "{tid}: {ev}"
        );
        match want_from {
            Some(from) => {
                assert_eq!(ev["payload"]["from"], from, "{tid}: {ev}");
                assert_eq!(ev["payload"]["to"], "blocked", "{tid}: {ev}");
            }
            None => {
                assert!(ev["payload"].get("from").is_none(), "{tid}: {ev}");
                assert!(ev["payload"].get("to").is_none(), "{tid}: {ev}");
            }
        }
        match want_reason_in_payload {
            Some(reason) => {
                assert_eq!(ev["payload"]["blocked_reason"], reason, "{tid}: {ev}");
            }
            None => {
                assert!(ev["payload"].get("blocked_reason").is_none(), "{tid}: {ev}");
            }
        }
    }

    for untouched in [&t_done, &t_dropped, &t_other_dev] {
        assert!(
            !events.iter().any(|e| {
                e["type"] == "task_updated"
                    && e["task"] == untouched.as_str()
                    && e["payload"]["cause"] == "device_revoked"
            }),
            "untouched task {untouched} must not emit device_revoked task_updated"
        );
    }

    // Operators/agents can now reassign, reopen+claim, or drop affected tasks without hitting
    // `check_wait_for_device` refusals.
    let (s, reopened) = t
        .patch(
            ME,
            &t_open_auto,
            json!({ "status": "open", "blocked_reason": null, "wait_for_device": "keep-mac" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{reopened}");
    assert_eq!(reopened["wait_for_device"], "keep-mac");

    let (s, cleared_open) = t
        .patch(
            ME,
            &t_open_manual,
            json!({ "status": "open", "blocked_reason": null }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{cleared_open}");
    let claimed = t
        .ok(
            "POST",
            &format!("/v1/tasks/{t_open_manual}/claim"),
            Some(ME),
            Some(json!({ "agent": ME })),
        )
        .await;
    assert_eq!(claimed["status"], "doing", "{claimed}");

    let (s, dropped_wait) = t
        .patch(
            ME,
            &t_review,
            json!({ "status": "dropped", "reason": "host retired" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{dropped_wait}");
    assert_eq!(dropped_wait["status"], "dropped");
}

#[tokio::test]
async fn auto_task_rejects_requires_for_control_service_host_and_no_schedule_devices() {
    let t = T::new();
    const OTHER: &str = "t3:other";
    t.register(ME, Some(REPO), None).await;
    t.register(OTHER, Some(REPO), None).await;
    t.ok(
        "POST",
        "/v1/boards",
        Some(ME),
        Some(json!({
            "slug": "ops",
            "title": "Ops",
            "repos": [REPO],
            "autopilot": true
        })),
    )
    .await;

    // Register devices covering each role/taint combination:
    // - `board-host`: control with explicit `role=control:no_schedule`
    // - `approver-box`: control with implicit role taint (empty explicit taints)
    // - `worker-host`: service_host with implicit role taint
    // - `maint-runner`: runner with explicit `maintenance=true:no_schedule`
    // - `air-runner`: runner with soft `weight=heavy:prefer_no_schedule` (schedulable)
    // - `pro-runner`: untainted runner (schedulable)
    for (name, patch) in [
        (
            "board-host",
            json!({
                "role": "control",
                "taints": [{ "key": "role", "value": "control", "effect": "no_schedule" }]
            }),
        ),
        ("approver-box", json!({ "role": "control" })),
        ("worker-host", json!({ "role": "service_host" })),
        (
            "maint-runner",
            json!({
                "role": "runner",
                "taints": [{ "key": "maintenance", "value": "true", "effect": "no_schedule" }]
            }),
        ),
        (
            "air-runner",
            json!({
                "role": "runner",
                "taints": [{ "key": "weight", "value": "heavy", "effect": "prefer_no_schedule" }]
            }),
        ),
        ("pro-runner", json!({ "role": "runner" })),
    ] {
        let (s, created) = t
            .as_user("POST", "/v1/admin/devices", Some(json!({ "name": name })))
            .await;
        assert_eq!(s.as_u16(), 200, "{name}: {created}");
        let (s, patched) = t
            .as_user("PATCH", &format!("/v1/admin/devices/{name}"), Some(patch))
            .await;
        assert_eq!(s.as_u16(), 200, "{name}: {patched}");
    }

    // 1. POST /v1/tasks on an autopilot board rejects device:<host> for control, service_host,
    //    and no_schedule runner devices without matching tolerations.
    for (dev, want_substr) in [
        (
            "board-host",
            "control device board-host (role=control:no_schedule)",
        ),
        (
            "approver-box",
            "control device approver-box (role=control:no_schedule)",
        ),
        (
            "worker-host",
            "service_host device worker-host (role=service-host:no_schedule)",
        ),
        (
            "maint-runner",
            "device maint-runner with no_schedule taint maintenance=true:no_schedule",
        ),
    ] {
        let cap = format!("device:{dev}");
        let (code, err, v) = t
            .fail(
                "POST",
                "/v1/tasks",
                Some(ME),
                Some(json!({
                    "board": "ops",
                    "agent": ME,
                    "title": format!("Run on {dev}"),
                    "requires": [cap]
                })),
            )
            .await;
        assert_eq!((code, err.as_str()), (400, "invalid"), "{dev}: {v}");
        let msg = v["message"].as_str().unwrap_or("");
        let next = v["next"].as_str().unwrap_or("");
        assert!(
            msg.contains(want_substr),
            "{dev}: expected {want_substr:?} in error {msg:?}"
        );
        assert!(
            next.contains(&format!("omit {cap}")) && next.contains("auto=false"),
            "{dev}: expected actionable next hint, got {next:?}"
        );
    }

    // 2. Schedulable runners (untainted or PreferNoSchedule-only), unregistered device tags, and
    //    explicitly tolerated NoSchedule devices remain allowed on auto tasks.
    for (title, body) in [
        (
            "Untainted runner",
            json!({
                "board": "ops",
                "agent": ME,
                "title": "Untainted runner",
                "requires": ["device:pro-runner"]
            }),
        ),
        (
            "PreferNoSchedule runner",
            json!({
                "board": "ops",
                "agent": ME,
                "title": "PreferNoSchedule runner",
                "requires": ["device:air-runner"]
            }),
        ),
        (
            "Unregistered device",
            json!({
                "board": "ops",
                "agent": ME,
                "title": "Unregistered device",
                "requires": ["device:future-runner"]
            }),
        ),
        (
            "Explicitly tolerated control device",
            json!({
                "board": "ops",
                "agent": ME,
                "title": "Explicitly tolerated control device",
                "requires": ["device:board-host"],
                "tolerations": [{ "key": "role", "value": "control", "effect": "no_schedule" }]
            }),
        ),
    ] {
        let created = t.ok("POST", "/v1/tasks", Some(ME), Some(body)).await;
        assert_eq!(created["auto"], true, "{title}: {created}");
    }

    // Removing the matching toleration on an auto task with device:board-host is rejected.
    let tolerated_id = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "ops",
                "agent": ME,
                "title": "Drop toleration check",
                "requires": ["device:board-host"],
                "tolerations": [{ "key": "role", "value": "control", "effect": "no_schedule" }]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (s, v) = t
        .patch(ME, &tolerated_id, json!({ "tolerations": [] }))
        .await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert_eq!(v["code"], "invalid", "{v}");

    // 3. Non-auto tasks and pending proposals may still carry requires device:board-host,
    //    but enabling auto=true later (via PATCH or approved-accept) is rejected until cleared.
    let manual_id = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "ops",
                "agent": ME,
                "title": "Manual control-host task",
                "auto": false,
                "requires": ["device:board-host"]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (s, v) = t.patch(ME, &manual_id, json!({ "auto": true })).await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert_eq!(v["code"], "invalid", "{v}");

    // Clearing requires alongside auto=true succeeds.
    let (s, fixed) = t
        .patch(ME, &manual_id, json!({ "auto": true, "requires": [] }))
        .await;
    assert_eq!(s.as_u16(), 200, "{fixed}");
    assert_eq!(fixed["auto"], true);
    assert!(fixed.get("requires").is_none(), "{fixed}");

    // Setting requires device:board-host on an existing auto task via PATCH is rejected.
    let (s, v) = t
        .patch(ME, &manual_id, json!({ "requires": ["device:board-host"] }))
        .await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert_eq!(v["code"], "invalid", "{v}");

    // Pending proposal accepted by another agent: setting auto=true + requires=device:board-host
    // together is rejected cleanly.
    let prop_id = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "ops",
                "agent": ME,
                "title": "Proposal: clean board-host db",
                "proposal": true
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop_id}/notes"),
        Some(OTHER),
        Some(json!({
            "agent": OTHER,
            "kind": "decision",
            "text": "verdict: accept — valid cleanup"
        })),
    )
    .await;
    let (s, v) = t
        .patch(
            OTHER,
            &prop_id,
            json!({ "auto": true, "requires": ["device:board-host"] }),
        )
        .await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert_eq!(v["code"], "invalid", "{v}");

    // Pending proposal that already carries requires=device:board-host is also rejected on
    // approved-accept before mutating auto or ranks.
    let prop_ctrl_id = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "ops",
                "agent": ME,
                "title": "Proposal: control host pre-tagged",
                "proposal": true,
                "requires": ["device:board-host"]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (code, err, v) = t
        .fail(
            "POST",
            &format!("/v1/tasks/{prop_ctrl_id}/approved-accept"),
            Some(ME),
            Some(json!({ "agent": ME, "said": "accept it" })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"), "{v}");

    // 4. Legacy pre-existing auto task with requires=device:board-host can still be edited for
    //    unrelated fields, cleared, turned manual, or dropped, but cannot be reopened as auto
    //    while still requiring device:board-host.
    let legacy_id = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "board": "ops",
                "agent": ME,
                "title": "Legacy broken task",
                "auto": false,
                "requires": ["device:board-host"]
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    t.exec(&format!(
        "UPDATE tasks SET auto = 1 WHERE id = '{legacy_id}'"
    ));

    let (s, renamed) = t
        .patch(ME, &legacy_id, json!({ "title": "Legacy renamed" }))
        .await;
    assert_eq!(s.as_u16(), 200, "{renamed}");
    let (s, dropped) = t
        .patch(
            ME,
            &legacy_id,
            json!({ "status": "dropped", "reason": "obsolete" }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{dropped}");
    let (s, reopen_bad) = t.patch(ME, &legacy_id, json!({ "status": "open" })).await;
    assert_eq!(s.as_u16(), 400, "{reopen_bad}");
    assert_eq!(reopen_bad["code"], "invalid", "{reopen_bad}");
    let (s, reopen_ok) = t
        .patch(ME, &legacy_id, json!({ "status": "open", "requires": [] }))
        .await;
    assert_eq!(s.as_u16(), 200, "{reopen_ok}");
    assert!(reopen_ok.get("requires").is_none(), "{reopen_ok}");
}
