//! The client repeats a read the reverse proxy failed while the server restarts, never a
//! write, and says what to do when the failure outlasts its repeats.

mod common;

use std::path::PathBuf;
use std::time::Duration;

use board::client::{Client, SnapshotQuery};
use board::config::{Config, Home};
use board::identity::RepoInfo;
use board::ops::{self, Ctx, Evidence, TaskChanges};
use board_proto::{SnapshotFormat, SnapshotKind, TaskDetail, TaskId, TaskStatus};
use common::*;

/// Two repeats without waiting, so the tests never sleep.
const NO_PAUSE: &[Duration] = &[Duration::ZERO, Duration::ZERO];

fn client(stub: &Stub) -> Client {
    Client::new(
        &stub.url,
        TOKEN.into(),
        Some("t3:reader".parse().unwrap()),
        None,
    )
    .unwrap()
    .with_read_retries(NO_PAUSE)
}

fn ctx(stub: &Stub) -> Ctx {
    Ctx {
        home: Home::at(PathBuf::from("/nonexistent")),
        config: Config::default(),
        device: DEVICE.parse().unwrap(),
        client: client(stub),
        repo: RepoInfo::default(),
        known: None,
    }
}

fn task_detail_fixture(id: &str, title: &str) -> TaskDetail {
    TaskDetail {
        task: task_fixture(id, title),
        notes: vec![],
        evidence: vec![],
        blocks: vec![],
        children: vec![],
        child_tasks: vec![],
        asks: vec![],
        history: vec![],
        handles: Default::default(),
    }
}

fn snapshot_query() -> SnapshotQuery {
    SnapshotQuery {
        agent: "t3:reader".parse().unwrap(),
        kind: SnapshotKind::Delta,
        since: None,
        format: SnapshotFormat::Lines,
        board: None,
    }
}

#[tokio::test]
async fn a_read_the_proxy_failed_once_returns_the_next_answer() {
    let stub = Stub::start();
    stub.on("GET /v1/boards", [board_fixture("factory", &[])])
        .once_error("GET /v1/boards", 502, "internal", "bad gateway");

    let boards = client(&stub).boards().await.unwrap();

    assert_eq!(boards.len(), 1);
    assert_eq!(stub.requests_to("GET /v1/boards").len(), 2);
}

#[tokio::test]
async fn a_read_that_keeps_failing_says_the_server_may_be_restarting() {
    let stub = Stub::start();
    stub.on_status("GET /v1/boards", 503, "<html>Service Unavailable</html>");

    let err = client(&stub).boards().await.unwrap_err();

    let text = format!("{err:#}");
    assert!(
        text.contains(
            "the board server may be restarting (it answered 503 Service Unavailable 3 times): \
             no change was sent, so it is safe to repeat in a few seconds"
        ),
        "{text}"
    );
    assert!(!text.contains("this call only reads"), "{text}");
    assert_eq!(stub.requests_to("GET /v1/boards").len(), 3);
}

#[tokio::test]
async fn mutating_ops_pre_write_read_failure_says_no_change_was_sent() {
    let stub = Stub::start();
    let id: TaskId = "factory-1".parse().unwrap();

    // task_update pre-write version GET hits 502.
    stub.on_status("GET /v1/tasks/factory-1", 502, "<html>Bad Gateway</html>");
    let err = ops::task_update(
        &ctx(&stub),
        &id,
        TaskChanges {
            status: Some(TaskStatus::Review),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    let text = format!("{err:#}");
    assert!(
        text.contains(
            "the board server may be restarting (it answered 502 Bad Gateway 3 times): \
             no change was sent, so it is safe to repeat in a few seconds"
        ),
        "{text}"
    );
    assert!(!text.contains("this call only reads"), "{text}");
    assert_eq!(stub.requests_to("GET /v1/tasks/factory-1").len(), 3);
    assert_eq!(stub.requests_to("PATCH /v1/tasks/factory-1").len(), 0);

    // task_done pre-write version GET hits 503.
    stub.clear();
    stub.on_status(
        "GET /v1/tasks/factory-1",
        503,
        "<html>Service Unavailable</html>",
    );
    let err = ops::task_done(
        &ctx(&stub),
        &id,
        Evidence {
            checks: vec![("cargo test".into(), 0)],
            ..Default::default()
        },
        None,
        false,
    )
    .await
    .unwrap_err();
    let text = format!("{err:#}");
    assert!(
        text.contains(
            "the board server may be restarting (it answered 503 Service Unavailable 3 times): \
             no change was sent, so it is safe to repeat in a few seconds"
        ),
        "{text}"
    );
    assert!(!text.contains("this call only reads"), "{text}");
    assert_eq!(stub.requests_to("GET /v1/tasks/factory-1").len(), 3);
    assert_eq!(stub.requests_to("POST /v1/tasks/factory-1/done").len(), 0);

    // handoff_set pre-write version GET hits 504.
    stub.clear();
    stub.on_status(
        "GET /v1/agents/t3%3Areader/handoff",
        504,
        "<html>Gateway Timeout</html>",
    );
    let err = ops::handoff_set(&ctx(&stub), "now".into(), "next".into(), "none".into())
        .await
        .unwrap_err();
    let text = format!("{err:#}");
    assert!(
        text.contains(
            "the board server may be restarting (it answered 504 Gateway Timeout 3 times): \
             no change was sent, so it is safe to repeat in a few seconds"
        ),
        "{text}"
    );
    assert!(!text.contains("this call only reads"), "{text}");
    assert_eq!(
        stub.requests_to("GET /v1/agents/t3%3Areader/handoff").len(),
        3
    );
    assert_eq!(
        stub.requests_to("PUT /v1/agents/t3%3Areader/handoff").len(),
        0
    );
}

#[tokio::test]
async fn task_update_patch_failure_is_not_retried_and_keeps_check_guidance() {
    let stub = Stub::start();
    let id: TaskId = "factory-1".parse().unwrap();
    stub.on(
        "GET /v1/tasks/factory-1",
        task_detail_fixture("factory-1", "Test task"),
    )
    .on_status("PATCH /v1/tasks/factory-1", 502, "<html>Bad Gateway</html>");

    let err = ops::task_update(
        &ctx(&stub),
        &id,
        TaskChanges {
            status: Some(TaskStatus::Review),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();

    let text = format!("{err:#}");
    assert!(
        text.contains(
            "the board server may be restarting (it answered 502 Bad Gateway): \
             check with a read whether this change took effect before you repeat it"
        ),
        "{text}"
    );
    assert!(!text.contains("no change was sent"), "{text}");
    assert!(!text.contains("safe to repeat"), "{text}");
    assert_eq!(stub.requests_to("GET /v1/tasks/factory-1").len(), 1);
    assert_eq!(stub.requests_to("PATCH /v1/tasks/factory-1").len(), 1);
}

#[tokio::test]
async fn a_read_repeats_after_a_gateway_timeout() {
    let stub = Stub::start();
    stub.on("GET /v1/boards", [board_fixture("factory", &[])])
        .once_error("GET /v1/boards", 504, "internal", "gateway timeout");

    client(&stub).boards().await.unwrap();

    assert_eq!(stub.requests_to("GET /v1/boards").len(), 2);
}

#[tokio::test]
async fn a_snapshot_repeats_only_when_the_server_was_not_reached() {
    let stub = Stub::start();
    stub.on(
        "GET /v1/snapshot",
        snapshot_fixture(SnapshotKind::Delta, "ok", 7),
    )
    .once_error("GET /v1/snapshot", 502, "internal", "bad gateway");
    let client = client(&stub);

    client.snapshot(&snapshot_query()).await.unwrap();
    assert_eq!(stub.requests_to("GET /v1/snapshot").len(), 2);

    // A 504's answer may be lost after the server moved the alert cursor: never repeated.
    stub.clear();
    stub.once_error("GET /v1/snapshot", 504, "internal", "gateway timeout");
    let err = client.snapshot(&snapshot_query()).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("may be restarting (it answered 504 Gateway Timeout)"),
        "{err:#}"
    );
    assert_eq!(stub.requests_to("GET /v1/snapshot").len(), 1);
}

#[tokio::test]
async fn a_write_the_proxy_failed_is_not_repeated() {
    let stub = Stub::start();
    stub.on_status(
        "POST /v1/tasks/factory-1/claim",
        502,
        "<html>Bad Gateway</html>",
    );
    let id: TaskId = "factory-1".parse().unwrap();

    let err = client(&stub).task_action(&id, "claim").await.unwrap_err();

    let text = format!("{err:#}");
    assert!(
        text.contains("the board server may be restarting (it answered 502 Bad Gateway)")
            && text.contains("check with a read whether this change took effect"),
        "{text}"
    );
    assert_eq!(stub.requests_to("POST /v1/tasks/factory-1/claim").len(), 1);
}

#[tokio::test]
async fn a_client_without_read_retries_sends_each_read_once() {
    let stub = Stub::start();
    stub.on_status("GET /v1/boards", 502, "<html>Bad Gateway</html>");
    let client = Client::new(&stub.url, TOKEN.into(), None, None).unwrap();

    client.boards().await.unwrap_err();

    assert_eq!(stub.requests_to("GET /v1/boards").len(), 1);
}

#[tokio::test]
async fn other_server_errors_are_not_repeated() {
    let stub = Stub::start();
    stub.on_error(
        "GET /v1/boards",
        500,
        "internal",
        "database is locked",
        "retry",
    );

    let err = client(&stub).boards().await.unwrap_err();

    assert!(!format!("{err:#}").contains("restarting"), "{err:#}");
    assert_eq!(stub.requests_to("GET /v1/boards").len(), 1);
}

#[tokio::test]
async fn client_calls_device_registry_and_usage_bucket_endpoints() {
    use board_proto::{
        AdminUpdateDevice, ApprovedDeviceDrain, ApprovedDeviceUpdate, DeviceCapacity,
        DeviceHeartbeat, DeviceRole, DeviceStatus, PutUsageBucket, PutUsageBucketReserve, Taint,
        TaintEffect, UsageWindow,
    };
    use serde_json::json;

    let stub = Stub::start();
    let now: board_proto::Timestamp = "2026-11-24T08:00:00Z".parse().unwrap();
    let entry = json!({
        "name": "mac-pro",
        "role": "runner",
        "status": "online",
        "drain": false,
        "os": "macos",
        "arch": "arm64",
        "capacity": { "weight_units": 12, "mem_gib": 48, "cpu_cores": 14 },
        "free_units": 8,
        "capabilities": ["os:macos"],
        "runners": ["acp"],
        "repos": ["github.com/example/app"],
        "taints": [],
        "preference": 10,
        "protocol_features": ["v1-json"],
        "heartbeat_at": now,
    });
    let bucket = json!({
        "provider": "antigravity",
        "account": "default",
        "five_hour": { "percent": 15.0 },
        "read_at": now,
        "device": "mac-pro",
        "reserve": 5.5,
    });
    stub.on("PUT /v1/devices/mac-pro/heartbeat", entry.clone())
        .on("GET /v1/devices", json!([entry.clone()]))
        .on("PATCH /v1/admin/devices/mac-pro", entry.clone())
        .on(
            "POST /v1/admin/devices/mac-pro/approved-drain",
            entry.clone(),
        )
        .on("POST /v1/admin/devices/mac-pro/approved-update", entry)
        .on("PUT /v1/usage/antigravity/default", bucket.clone())
        .on("PUT /v1/usage/antigravity/default/reserve", bucket.clone())
        .on(
            "POST /v1/usage/antigravity/default/approved",
            bucket.clone(),
        )
        .on("GET /v1/usage/buckets", json!([bucket]));

    let c = client(&stub);
    let dev: board_proto::DeviceName = "mac-pro".parse().unwrap();
    let hb = c
        .device_heartbeat(
            &dev,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("arm64".into()),
                capacity: Some(DeviceCapacity {
                    weight_units: 12,
                    mem_gib: Some(48),
                    cpu_cores: Some(14),
                }),
                free_units: Some(8),
                memory: None,
                capabilities: vec!["os:macos".into()],
                runners: vec!["acp".into()],
                repos: vec!["github.com/example/app".into()],
                protocol_features: vec!["v1-json".into()],
                t3_list_holds: None,

                harness_list_holds: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(hb.status, DeviceStatus::Online);
    assert_eq!(c.list_devices().await.unwrap().len(), 1);
    let admin = c
        .admin_update_device(
            &dev,
            &AdminUpdateDevice {
                role: Some(DeviceRole::Runner),
                taints: Some(vec![Taint {
                    key: "weight".into(),
                    value: Some("heavy".into()),
                    effect: TaintEffect::PreferNoSchedule,
                }]),
                preference: Some(10),
                drain: Some(false),
                sleepable: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(admin.name, dev);

    let drained = c
        .approved_drain_device(
            &dev,
            &ApprovedDeviceDrain {
                said: "drain mac-pro".into(),
                drain: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(drained.name, dev);
    assert_eq!(
        stub.requests_to("POST /v1/admin/devices/mac-pro/approved-drain")[0].body,
        json!({ "said": "drain mac-pro", "drain": true })
    );

    let updated = c
        .approved_update_device(
            &dev,
            &ApprovedDeviceUpdate {
                said: "set mac-pro preference to 5".into(),
                role: None,
                taints: None,
                preference: Some(5),
                drain: None,
                sleepable: Some(true),
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.name, dev);
    assert_eq!(
        stub.requests_to("POST /v1/admin/devices/mac-pro/approved-update")[0].body,
        json!({ "said": "set mac-pro preference to 5", "preference": 5, "sleepable": true })
    );

    let b = c
        .put_usage_bucket(
            "antigravity",
            "default",
            &PutUsageBucket {
                five_hour: Some(UsageWindow {
                    percent: 15.0,
                    resets_at: None,
                }),
                seven_day: None,
                read_at: now,
            },
        )
        .await
        .unwrap();
    assert_eq!(b.provider, "antigravity");
    let r = c
        .put_usage_bucket_reserve(
            "antigravity",
            "default",
            &PutUsageBucketReserve {
                reserve: Some(5.5),
                until: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(r.reserve, Some(5.5));
    let approved = c
        .approved_usage_bucket_reserve(
            "antigravity",
            "default",
            &board_proto::ApprovedUsageReserve {
                said: "user approved".into(),
                reserve: Some(5.5),
                until: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(approved.provider, "antigravity");
    assert_eq!(approved.account, "default");
    assert_eq!(approved.reserve, Some(5.5));
    assert_eq!(c.list_usage_buckets().await.unwrap().len(), 1);
}

#[tokio::test]
async fn lease_retries_proxy_errors_and_reports_idempotent_guidance_when_exhausted() {
    use board_proto::{CreateLeases, Lease, LeaseResult};

    let stub = Stub::start();
    let agent: board_proto::AgentId = "t3:reader".parse().unwrap();
    let req = CreateLeases {
        agent: agent.clone(),
        repo: "github.com/acme/web".into(),
        globs: vec!["src/lib.rs".into()],
        task: None,
        ttl_secs: None,
    };
    let result = LeaseResult {
        leases: vec![Lease {
            id: 11,
            agent,
            task: None,
            repo: "github.com/acme/web".into(),
            glob: "src/lib.rs".into(),
            expires_at: "2026-12-25T12:00:00Z".parse().unwrap(),
            created_at: None,
        }],
        conflicts: vec![],
        later_conflicts: vec![],
        warning: None,
    };

    // 1. Transient 502 on idempotent POST /v1/leases retries and succeeds.
    stub.on("POST /v1/leases", result).once_error(
        "POST /v1/leases",
        502,
        "internal",
        "bad gateway",
    );
    let got = client(&stub).lease(&req).await.unwrap();
    assert_eq!(got.leases[0].id, 11);
    assert_eq!(stub.requests_to("POST /v1/leases").len(), 2);

    // 2. Persistent 503 exhausts read_retries and reports idempotent retry guidance.
    stub.clear();
    stub.on_status("POST /v1/leases", 503, "<html>Service Unavailable</html>");
    let err = client(&stub).lease(&req).await.unwrap_err();
    let text = format!("{err:#}");
    assert!(
        text.contains(
            "the board server may be restarting (it answered 503 Service Unavailable 3 times): \
             this call is idempotent, so it is safe to repeat in a few seconds"
        ),
        "{text}"
    );
    assert_eq!(stub.requests_to("POST /v1/leases").len(), 3);

    // 3. Without read_retries, proxy 502 is sent once.
    stub.clear();
    stub.on_status("POST /v1/leases", 502, "<html>Bad Gateway</html>");
    let plain = Client::new(
        &stub.url,
        TOKEN.into(),
        Some("t3:reader".parse().unwrap()),
        None,
    )
    .unwrap();
    plain.lease(&req).await.unwrap_err();
    assert_eq!(stub.requests_to("POST /v1/leases").len(), 1);
}

#[tokio::test]
async fn client_transparently_negotiates_and_decodes_gzip_responses() {
    use std::sync::{Arc, Mutex};

    use axum::extract::Request;
    use axum::http::header;
    use axum::middleware::{self, Next};
    use axum::response::Response;
    use board::client::TaskQuery;
    use board_proto::{
        AgentRole, BoardSlug, CreateBoard, CreateTask, Priority, RegisterAgent, Runtime,
    };
    use board_server::{AppState, Db, ManualClock, ServerConfig, app};

    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(&dir.path().join("board.db")).unwrap();
    let config = ServerConfig::new("unused.db");
    let clock = ManualClock::new("2026-12-25T12:00:00Z".parse().unwrap());
    let state = AppState::new(db, &config, Arc::new(clock));
    let token = state.create_device(&"mac".parse().unwrap(), false).unwrap();

    #[derive(Debug, Clone)]
    struct WireRecord {
        path: String,
        accept_encoding: Option<String>,
        content_encoding: Option<String>,
    }

    let records: Arc<Mutex<Vec<WireRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let captured = records.clone();
    let router = app(state.clone()).layer(middleware::from_fn(move |req: Request, next: Next| {
        let captured = captured.clone();
        async move {
            let path = req.uri().path().to_owned();
            let accept_encoding = req
                .headers()
                .get(header::ACCEPT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let resp: Response = next.run(req).await;
            let content_encoding = resp
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            captured.lock().unwrap().push(WireRecord {
                path,
                accept_encoding,
                content_encoding,
            });
            resp
        }
    }));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let agent: board_proto::AgentId = "t3:reader".parse().unwrap();
    let client = Client::new(
        &format!("http://{addr}"),
        token,
        Some(agent.clone()),
        Some(Duration::from_secs(10)),
    )
    .unwrap();

    let board: BoardSlug = "factory".parse().unwrap();
    client
        .create_board(&CreateBoard {
            slug: board.clone(),
            title: "Factory".into(),
            goal: String::new(),
            repos: vec![],
            autopilot: false,
            home_devices: vec![],
            temporary: false,
        })
        .await
        .unwrap();
    client
        .register(&RegisterAgent {
            id: agent.clone(),
            runtime: Runtime::Antigravity,
            device: "mac".parse().unwrap(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: None,
            cwd: None,
            native_ids: Default::default(),
            forked_from: None,
            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let expected_body = "Compressed end-to-end payload verification text. ".repeat(16);
    let mut created_ids = Vec::new();
    for idx in 0..8 {
        let task = client
            .create_task(&CreateTask {
                board: board.clone(),
                agent: agent.clone(),
                title: format!("Gzip roundtrip task #{idx}"),
                body: format!("[{idx}] {expected_body}"),
                acceptance: format!("check #{idx}"),
                parent: None,
                blockers: vec![],
                priority: Priority::P2,
                auto: None,
                not_before: None,
                claim: false,
                repo: None,
                weight: None,
                resource_units: None,
                requires: vec![],
                tolerations: vec![],
                conflict_keys: vec![],
                affinity: None,
                preferred_runner: None,
                rank: None,
                rank_top: false,
                before: None,
                after: None,
                origin: None,
                size: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
            })
            .await
            .unwrap();
        created_ids.push(task.id);
    }

    records.lock().unwrap().clear();
    let listed = client
        .tasks(&TaskQuery {
            board: Some(board),
            limit: Some(100),
            ..Default::default()
        })
        .await
        .unwrap();

    assert_eq!(listed.len(), 8);
    for (idx, task) in listed.iter().enumerate() {
        assert_eq!(task.id, created_ids[idx]);
        assert_eq!(task.title, format!("Gzip roundtrip task #{idx}"));
        assert_eq!(task.body, format!("[{idx}] {expected_body}"));
    }

    let seen = records.lock().unwrap().clone();
    let list_rec = seen
        .iter()
        .find(|r| r.path == "/v1/tasks")
        .expect("recorded GET /v1/tasks");
    assert!(
        list_rec
            .accept_encoding
            .as_deref()
            .is_some_and(|v| v.contains("gzip")),
        "Client must advertise gzip in Accept-Encoding: {list_rec:?}"
    );
    assert_eq!(
        list_rec.content_encoding.as_deref(),
        Some("gzip"),
        "board-server must compress GET /v1/tasks with gzip: {list_rec:?}"
    );

    server.abort();
}
