//! Reads run on the read-only pool: they never wait for the writer, and they see the last
//! commit, not a write in progress.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

use super::{REPO, T};

const ME: &str = "t3:me";

/// Fails when a read waits for the writer instead of answering.
async fn promptly(read: impl Future<Output = Value>) -> Value {
    tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .expect("the read waited for the writer")
}

#[tokio::test]
async fn reads_answer_while_a_write_holds_the_writer() {
    let t = T::new();
    t.board("app", &[REPO]).await;
    t.register(ME, Some(REPO), Some("main")).await;
    let task = t.task(ME, "app", "Committed title").await;

    // A write transaction holds the writer, with a change it has not committed.
    let (held, wait_held) = mpsc::channel();
    let (release, wait_release) = mpsc::channel::<()>();
    let db = t.state.db().clone();
    let settings = t.state.settings().clone();
    let now = t.state.now();
    let update = format!("UPDATE tasks SET title = 'Uncommitted title' WHERE id = '{task}'");
    let writer = thread::spawn(move || {
        db.write(
            || now,
            &settings,
            |cx| {
                cx.db.execute(&update, [])?;
                held.send(()).unwrap();
                // The test ends the write; it rolls back if the test panics first.
                wait_release
                    .recv()
                    .map_err(|e| crate::Error::Internal(e.to_string()))?;
                Ok(())
            },
        )
    });
    wait_held.recv().unwrap();

    let stats = promptly(t.ok("GET", "/v1/stats", Some(ME), None)).await;
    assert!(stats.is_object(), "{stats}");
    let tasks = promptly(t.ok("GET", "/v1/tasks?board=app", Some(ME), None)).await;
    assert_eq!(tasks[0]["title"], json!("Committed title"));
    let detail = promptly(t.ok("GET", &format!("/v1/tasks/{task}"), Some(ME), None)).await;
    assert_eq!(detail["task"]["title"], json!("Committed title"));
    // The user's look at an agent's snapshot moves nothing, so it reads too.
    let look = promptly(async {
        let (status, body) = t
            .as_user("GET", &format!("/v1/snapshot?agent={ME}&kind=full"), None)
            .await;
        assert!(status.is_success(), "{status} {body}");
        body
    })
    .await;
    assert!(
        look["text"].as_str().unwrap().contains("Committed title"),
        "{look}"
    );

    release.send(()).unwrap();
    writer.join().unwrap().unwrap();
    assert_eq!(t.get_task(&task).await["title"], json!("Uncommitted title"));
}

/// An agent's own snapshot holds the writer only to move its cursor: the render, which is
/// most of the work, runs on a read connection while another write is in progress.
#[tokio::test]
async fn an_agents_own_snapshot_renders_while_a_write_holds_the_writer() {
    let t = T::new();
    t.board("app", &[REPO]).await;
    t.register(ME, Some(REPO), Some("main")).await;
    let task = t.task(ME, "app", "Committed title").await;

    let (held, wait_held) = mpsc::channel();
    let (release, wait_release) = mpsc::channel::<()>();
    let db = t.state.db().clone();
    let settings = t.state.settings().clone();
    let now = t.state.now();
    let update = format!("UPDATE tasks SET title = 'Uncommitted title' WHERE id = '{task}'");
    let writer = thread::spawn(move || {
        db.write(
            || now,
            &settings,
            |cx| {
                cx.db.execute(&update, [])?;
                held.send(()).unwrap();
                wait_release
                    .recv()
                    .map_err(|e| crate::Error::Internal(e.to_string()))?;
                Ok(())
            },
        )
    });
    wait_held.recv().unwrap();

    let (reads, writes) = t.state.db().transactions();
    let rendered = t.state.on_read_then_write_read_done();
    let own = t.ok("GET", "/v1/snapshot?kind=full", Some(ME), None);
    tokio::pin!(own);
    // The render finishes its read transaction while the writer is held, then waits on the
    // writer to advance the cursor.
    tokio::select! {
        own = &mut own => panic!("answered while the writer was held: {own}"),
        done = tokio::time::timeout(Duration::from_secs(5), rendered) => {
            done.expect("the render waited for the writer")
                .expect("render notification dropped before firing");
        }
    }
    assert_eq!(t.state.db().transactions().1, writes);

    release.send(()).unwrap();
    writer.join().unwrap().unwrap();
    // It shows the state it rendered, as if it had run before the other write.
    let own = own.await;
    assert!(
        own["text"].as_str().unwrap().contains("Committed title"),
        "{own}"
    );
    assert_eq!(t.state.db().transactions(), (reads + 2, writes + 1));
    let cursor = t.count(&format!("SELECT cursor FROM agents WHERE id = '{ME}'"));
    assert_eq!(cursor, own["seq"].as_i64().unwrap());
}

/// Two snapshots of one agent at once, as from two tool calls: the one that advances
/// second was rendered before the first moved the cursor and the shown counts, so it is
/// rendered again and repeats nothing the first showed.
#[tokio::test]
async fn a_snapshot_rendered_before_the_agents_cursor_moved_is_rendered_again() {
    const PEER: &str = "t3:peer";
    let t = T::new();
    t.board("app", &[REPO]).await;
    t.register(ME, Some(REPO), Some("main")).await;
    t.register(PEER, Some(REPO), Some("main")).await;
    let mine = t.task(ME, "app", "Mine").await;
    assert!(t.claim(ME, &mine).await.0.is_success());
    t.ok("GET", "/v1/snapshot?kind=full", Some(ME), None).await;
    // News for ME: the board's counts change, and a peer leaves a note on its task.
    t.task(PEER, "app", "Another").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{mine}/notes"),
        Some(PEER),
        Some(json!({ "agent": PEER, "kind": "note", "text": "look at this" })),
    )
    .await;

    let db = t.state.db();
    let request = || crate::snapshot::Request {
        agent: ME.parse().unwrap(),
        kind: board_proto::SnapshotKind::Delta,
        since: None,
        format: board_proto::SnapshotFormat::default(),
        board: None,
    };
    let render = || {
        db.read(t.state.now(), t.state.settings(), |cx| {
            crate::snapshot::snapshot(cx, request())
        })
        .unwrap()
    };
    let advance = |rendered| {
        db.write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::snapshot::advance(cx, rendered),
        )
        .unwrap()
    };
    let (first, second) = (render(), render());
    assert_eq!(first.snapshot.text, second.snapshot.text);
    let first = advance(first);
    assert!(first.text.contains("changed your task"), "{}", first.text);
    assert!(first.text.contains("counts: open 1"), "{}", first.text);
    let second = advance(second);
    assert_eq!(second.text, "");
    assert_eq!(second.seq, first.seq);
    // Rendered after the cursor moved, a snapshot advances as it is.
    assert_eq!(advance(render()).text, "");
}

#[tokio::test]
async fn a_users_look_leaves_the_agents_cursor_and_an_agents_own_snapshot_moves_it() {
    let t = T::new();
    t.board("app", &[REPO]).await;
    t.register(ME, Some(REPO), Some("main")).await;
    t.task(ME, "app", "Some work").await;
    let cursor = || t.count(&format!("SELECT cursor FROM agents WHERE id = '{ME}'"));
    let before = cursor();
    let (status, _) = t
        .as_user("GET", &format!("/v1/snapshot?agent={ME}&kind=full"), None)
        .await;
    assert!(status.is_success());
    assert_eq!(cursor(), before);
    let own = t.ok("GET", "/v1/snapshot?kind=full", Some(ME), None).await;
    assert!(own["seq"].as_i64().unwrap() > before);
    assert_eq!(cursor(), own["seq"].as_i64().unwrap());
}

async fn send_as_device(
    t: &T,
    token: &str,
    method: &str,
    path: &str,
    body: Value,
) -> (axum::http::StatusCode, Value) {
    let bearer = format!("Bearer {token}");
    t.send(method, path, &[("authorization", &bearer)], Some(body))
        .await
}

async fn setup_autopilot_board(t: &T, slug: &str, parallel_tasks: u32) {
    let (status, body) = t
        .as_user(
            "POST",
            "/v1/boards",
            Some(json!({
                "slug": slug,
                "title": slug,
                "repos": [REPO],
                "autopilot": true,
            })),
        )
        .await;
    assert!(status.is_success(), "{status} {body}");
    let (status, body) = t
        .as_user(
            "PATCH",
            &format!("/v1/boards/{slug}"),
            Some(json!({ "parallel_tasks": parallel_tasks })),
        )
        .await;
    assert!(status.is_success(), "{status} {body}");
}

async fn create_runner_device(t: &T, name: &str, units: u32) -> String {
    let dev_name: board_proto::DeviceName = name.parse().unwrap();
    let tok = t.state.create_device(&dev_name, false).unwrap();
    let (s, b) = send_as_device(
        t,
        &tok,
        "PUT",
        &format!("/v1/devices/{name}/heartbeat"),
        json!({
            "role": "runner",
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "capacity": { "weight_units": units },
            "free_units": units,
        }),
    )
    .await;
    assert!(s.is_success(), "{s} {b}");
    tok
}

/// `POST /v1/dispatch/claim` runs candidate enumeration and read-only filtering on a read
/// connection while another write holds SQLite's writer lock, then acquires `BEGIN IMMEDIATE`
/// only for atomic revalidation and grant.
#[tokio::test]
async fn dispatch_claim_enumerates_and_filters_while_a_write_holds_the_writer() {
    let t = T::new();
    setup_autopilot_board(&t, "app", 2).await;
    t.register(ME, Some(REPO), Some("main")).await;
    let tok = create_runner_device(&t, "runner-a", 8).await;
    let tid = t.task(ME, "app", "Ready task for split lock").await;

    let (held, wait_held) = mpsc::channel();
    let (release, wait_release) = mpsc::channel::<()>();
    let db = t.state.db().clone();
    let settings = t.state.settings().clone();
    let now = t.state.now();
    let tid_clone = tid.clone();
    let writer = thread::spawn(move || {
        db.write(
            || now,
            &settings,
            |cx| {
                cx.db.execute(
                    "UPDATE tasks SET title = title WHERE id = ?1",
                    [tid_clone.as_str()],
                )?;
                held.send(()).unwrap();
                wait_release
                    .recv()
                    .map_err(|e| crate::Error::Internal(e.to_string()))?;
                Ok(())
            },
        )
    });
    wait_held.recv().unwrap();

    let (reads, writes) = t.state.db().transactions();
    let read_done = t.state.on_read_then_write_read_done();
    let claim_fut = send_as_device(
        &t,
        &tok,
        "POST",
        "/v1/dispatch/claim",
        json!({
            "device": "runner-a",
            "free_units": 8,
            "runners": ["acp", "deterministic"],
            "repos": [REPO],
            "max_claims": 1,
        }),
    );
    tokio::pin!(claim_fut);
    tokio::select! {
        resp = &mut claim_fut => panic!("claim answered while writer was held: {resp:?}"),
        done = tokio::time::timeout(Duration::from_secs(5), read_done) => {
            done.expect("dispatch/claim enumeration waited for the writer")
                .expect("read_done notification dropped before firing");
        }
    }
    // Enumeration & read-only filtering finished without starting a write transaction.
    assert_eq!(t.state.db().transactions().1, writes);

    release.send(()).unwrap();
    writer.join().unwrap().unwrap();

    let (status, resp) = claim_fut.await;
    assert!(status.is_success(), "{status} {resp}");
    let claimed = resp["claimed"].as_array().unwrap();
    assert_eq!(claimed.len(), 1, "{resp}");
    assert_eq!(claimed[0]["task_id"], json!(tid));
    assert!(t.state.db().transactions().0 > reads);
    assert_eq!(t.state.db().transactions().1, writes + 1);

    // Also prove the write transaction (`commit_claim`) itself runs zero `load_tasks`
    // batch-blocker queries and zero `WITH RECURSIVE` cluster CTEs.
    let tid2 = t.task(ME, "app", "Second ready task").await;
    let req = crate::ops::dispatch::validate_claim(board_proto::DispatchClaimRequest {
        device: "runner-a".parse().unwrap(),
        free_units: 8,
        memory: None,
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        capabilities: Vec::new(),
        repos: vec![REPO.to_owned()],
        supported_kinds: vec![board_proto::RunKind::Worker],
        quota_bucket: None,
        max_claims: Some(1),
    })
    .unwrap();
    let prepared = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            crate::ops::dispatch::prepare_claim(cx, req)
        })
        .unwrap();
    t.state.db().record_statements();
    let committed = t
        .state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prepared),
        )
        .unwrap();
    let write_stmts = t.state.db().recorded_statements();
    assert_eq!(committed.claimed.len(), 1);
    assert_eq!(
        committed.claimed[0].task_id.as_ref().unwrap().as_str(),
        tid2
    );
    assert!(
        !write_stmts
            .iter()
            .any(|s| s.contains(crate::store::BATCH_BLOCKERS)),
        "commit_claim must not run load_tasks / BATCH_BLOCKERS inside BEGIN IMMEDIATE:\n{write_stmts:#?}"
    );
    assert!(
        !write_stmts.iter().any(|s| s.contains("WITH RECURSIVE")),
        "commit_claim must not run recursive CTEs inside BEGIN IMMEDIATE:\n{write_stmts:#?}"
    );
    assert!(
        !write_stmts
            .iter()
            .any(|s| s.contains(crate::store::ALL_STATUS_COUNTS)),
        "commit_claim must use uncounted board lookup:\n{write_stmts:#?}"
    );
}

/// Overlapping `prepare_claim` phases followed by serialized `commit_claim` phases never
/// double-grant a task, never violate `parallel_tasks`, never double-acquire an exclusive
/// `conflict_key`, never oversubscribe a device's `free_units`, and never double-claim a task
/// claimed manually between read and write.
#[tokio::test]
async fn concurrent_dispatch_claim_revalidates_atomically_under_race() {
    use board_proto::{DispatchClaimRequest, DispatchHoldReason};

    let make_req = |device: &str, free_units: u32| {
        crate::ops::dispatch::validate_claim(DispatchClaimRequest {
            device: device.parse().unwrap(),
            free_units,
            memory: None,
            runners: vec!["acp".to_owned(), "deterministic".to_owned()],
            capabilities: Vec::new(),
            repos: vec![REPO.to_owned()],
            supported_kinds: vec![board_proto::RunKind::Worker],
            quota_bucket: None,
            max_claims: Some(1),
        })
        .unwrap()
    };

    // 1. Single ready task with parallel_tasks=2: two overlapping prepares -> exactly 1 grant.
    {
        let t = T::new();
        setup_autopilot_board(&t, "app", 2).await;
        t.register(ME, Some(REPO), Some("main")).await;
        create_runner_device(&t, "runner-a", 8).await;
        create_runner_device(&t, "runner-b", 8).await;
        let t1 = t.task(ME, "app", "Single task race").await;

        let db = t.state.db();
        let prep_a = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-a", 8))
            })
            .unwrap();
        let prep_b = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-b", 8))
            })
            .unwrap();
        let res_a = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prep_a),
            )
            .unwrap();
        let res_b = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-b", prep_b),
            )
            .unwrap();

        assert_eq!(res_a.claimed.len(), 1);
        assert_eq!(res_a.claimed[0].task_id.as_ref().unwrap().as_str(), t1);
        assert!(
            res_b.claimed.is_empty(),
            "second racer must not double-grant {t1}: {res_b:?}"
        );
        assert_eq!(
            t.count(&format!("SELECT COUNT(*) FROM runs WHERE task_id = '{t1}'")),
            1
        );
    }

    // 2. Two ready tasks with parallel_tasks=1: overlapping prepares -> 1 grant, 2nd held by ParallelTasks.
    {
        let t = T::new();
        setup_autopilot_board(&t, "app", 1).await;
        t.register(ME, Some(REPO), Some("main")).await;
        create_runner_device(&t, "runner-a", 8).await;
        create_runner_device(&t, "runner-b", 8).await;
        t.task(ME, "app", "Task one").await;
        t.task(ME, "app", "Task two").await;

        let db = t.state.db();
        let prep_a = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-a", 8))
            })
            .unwrap();
        let prep_b = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-b", 8))
            })
            .unwrap();
        let res_a = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prep_a),
            )
            .unwrap();
        let res_b = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-b", prep_b),
            )
            .unwrap();

        assert_eq!(res_a.claimed.len(), 1);
        assert!(res_b.claimed.is_empty(), "{res_b:?}");
        assert!(
            res_b
                .holds_summary
                .iter()
                .any(|h| h.reason == DispatchHoldReason::ParallelTasks),
            "expected ParallelTasks hold on second racer: {res_b:?}"
        );
        assert_eq!(
            t.count("SELECT COUNT(*) FROM runs WHERE kind = 'worker' AND state = 'leased'"),
            1
        );
    }

    // 3. Two ready tasks sharing an exclusive conflict_key (max=1) with parallel_tasks=2:
    //    overlapping prepares -> 1 grant, 2nd held by ConflictKey, 1 row in conflict_locks.
    {
        let t = T::new();
        setup_autopilot_board(&t, "app", 2).await;
        t.register(ME, Some(REPO), Some("main")).await;
        create_runner_device(&t, "runner-a", 8).await;
        create_runner_device(&t, "runner-b", 8).await;
        for title in ["Migrate A", "Migrate B"] {
            t.ok(
                "POST",
                "/v1/tasks",
                Some(ME),
                Some(json!({
                    "agent": ME,
                    "board": "app",
                    "title": title,
                    "auto": true,
                    "conflict_keys": [{ "key": "db:migrate", "max": 1 }],
                })),
            )
            .await;
        }

        let db = t.state.db();
        let prep_a = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-a", 8))
            })
            .unwrap();
        let prep_b = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-b", 8))
            })
            .unwrap();
        let res_a = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prep_a),
            )
            .unwrap();
        let res_b = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-b", prep_b),
            )
            .unwrap();

        assert_eq!(res_a.claimed.len(), 1);
        assert!(res_b.claimed.is_empty(), "{res_b:?}");
        assert!(
            res_b
                .holds_summary
                .iter()
                .any(|h| h.reason == DispatchHoldReason::ConflictKey),
            "expected ConflictKey hold on second racer: {res_b:?}"
        );
        assert_eq!(
            t.count("SELECT COUNT(*) FROM conflict_locks WHERE key = 'db:migrate'"),
            1
        );
    }

    // 4. Same-device concurrent claim race: free_units=2, two 2-unit tasks, parallel_tasks=2 ->
    //    1 grant, 2nd held by Capacity so device capacity is not oversubscribed.
    {
        let t = T::new();
        setup_autopilot_board(&t, "app", 2).await;
        t.register(ME, Some(REPO), Some("main")).await;
        create_runner_device(&t, "runner-a", 2).await;
        t.task(ME, "app", "Cap task 1").await;
        t.task(ME, "app", "Cap task 2").await;

        let db = t.state.db();
        let prep_1 = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-a", 2))
            })
            .unwrap();
        let prep_2 = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-a", 2))
            })
            .unwrap();
        let res_1 = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prep_1),
            )
            .unwrap();
        let res_2 = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prep_2),
            )
            .unwrap();

        assert_eq!(res_1.claimed.len(), 1);
        assert!(res_2.claimed.is_empty(), "{res_2:?}");
        assert!(
            res_2
                .holds_summary
                .iter()
                .any(|h| h.reason == DispatchHoldReason::Capacity),
            "expected Capacity hold on same-device racer: {res_2:?}"
        );
    }

    // 5. Manual `task_claim` committing between `prepare_claim` and `commit_claim` prevents
    //    dispatch from granting the already-claimed task.
    {
        let t = T::new();
        setup_autopilot_board(&t, "app", 2).await;
        t.register(ME, Some(REPO), Some("main")).await;
        create_runner_device(&t, "runner-a", 8).await;
        let t1 = t.task(ME, "app", "Manually claimed mid-race").await;

        let db = t.state.db();
        let prep = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-a", 8))
            })
            .unwrap();
        assert!(t.claim(ME, &t1).await.0.is_success());
        let res = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prep),
            )
            .unwrap();
        assert!(
            res.claimed.is_empty(),
            "dispatch must not grant task claimed between read and write: {res:?}"
        );
        assert_eq!(
            t.count("SELECT COUNT(*) FROM runs WHERE origin = 'managed'"),
            0
        );
    }

    // 6. Task edited to `auto: false` between `prepare_claim` and `commit_claim` is rejected
    //    by DB-level revalidation inside `BEGIN IMMEDIATE` (even though neither `doing` nor
    //    `active_runs` changed).
    {
        let t = T::new();
        setup_autopilot_board(&t, "app", 2).await;
        t.register(ME, Some(REPO), Some("main")).await;
        create_runner_device(&t, "runner-a", 8).await;
        let t1 = t.task(ME, "app", "Toggled non-auto mid-race").await;

        let db = t.state.db();
        let prep = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-a", 8))
            })
            .unwrap();
        assert_eq!(t.patch(ME, &t1, json!({ "auto": false })).await.0, 200);
        let res = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prep),
            )
            .unwrap();
        assert!(
            res.claimed.is_empty(),
            "dispatch must not grant task turned auto=false between read and write: {res:?}"
        );
        assert_eq!(
            t.count("SELECT COUNT(*) FROM runs WHERE origin = 'managed'"),
            0
        );
    }
}

/// Live concurrent HTTP `POST /v1/dispatch/claim` burst across multiple devices racing over a
/// board with `parallel_tasks = 2` and an exclusive `conflict_key` never double-grants or
/// violates caps.
#[tokio::test]
async fn live_concurrent_http_dispatch_claims_enforce_caps_and_locks() {
    let t = T::new();
    setup_autopilot_board(&t, "app", 2).await;
    t.register(ME, Some(REPO), Some("main")).await;

    let mut tokens = Vec::new();
    for i in 0..6 {
        let name = format!("runner-{i}");
        let tok = create_runner_device(&t, &name, 8).await;
        tokens.push((name, tok));
    }

    // 2 tasks sharing exclusive lock `shared:db` + 2 independent tasks.
    for i in 0..2 {
        t.ok(
            "POST",
            "/v1/tasks",
            Some(ME),
            Some(json!({
                "agent": ME,
                "board": "app",
                "title": format!("Locked task {i}"),
                "auto": true,
                "conflict_keys": [{ "key": "shared:db", "max": 1 }],
            })),
        )
        .await;
    }
    t.task(ME, "app", "Free task 1").await;
    t.task(ME, "app", "Free task 2").await;

    let futs: Vec<_> = tokens
        .iter()
        .map(|(name, tok)| {
            send_as_device(
                &t,
                tok,
                "POST",
                "/v1/dispatch/claim",
                json!({
                    "device": name,
                    "free_units": 8,
                    "runners": ["acp", "deterministic"],
                    "repos": [REPO],
                    "supported_kinds": ["worker"],
                    "max_claims": 2,
                }),
            )
        })
        .collect();
    let results = futures_util::future::join_all(futs).await;

    let mut claimed_tasks = std::collections::HashSet::new();
    let mut total_claimed = 0usize;
    for (status, body) in results {
        assert!(status.is_success(), "{status} {body}");
        for item in body["claimed"].as_array().unwrap() {
            total_claimed += 1;
            let tid = item["task_id"].as_str().unwrap().to_owned();
            assert!(
                claimed_tasks.insert(tid.clone()),
                "duplicate grant for {tid}"
            );
        }
    }
    assert_eq!(total_claimed, 2, "must grant exactly parallel_tasks=2");
    assert!(
        t.count("SELECT COUNT(*) FROM conflict_locks WHERE key = 'shared:db'") <= 1,
        "exclusive conflict_key shared:db must have at most 1 holder"
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM runs WHERE kind = 'worker' AND state = 'leased'"),
        2
    );
}

/// Concurrent mutations to worker scheduling fields (`expedited`, `weight`, `resource_units`,
/// `preferred_runner`, `affinity`) between `prepare_claim` and `commit_claim` invalidate the
/// stale candidate inside `revalidate_candidate_db`, while non-scheduling metadata edits that
/// bump `version` still grant cleanly.
#[tokio::test]
async fn worker_revalidation_rejects_concurrent_scheduling_field_edits() {
    use board_proto::DispatchClaimRequest;

    let make_req = |device: &str| {
        crate::ops::dispatch::validate_claim(DispatchClaimRequest {
            device: device.parse().unwrap(),
            free_units: 8,
            memory: None,
            runners: vec!["acp".to_owned(), "claude".to_owned()],
            capabilities: Vec::new(),
            repos: vec![REPO.to_owned()],
            supported_kinds: vec![board_proto::RunKind::Worker],
            quota_bucket: None,
            max_claims: Some(1),
        })
        .unwrap()
    };

    let prepare_and_commit_after_mutation =
        |label: &'static str, initial_fields: Value, mutation: Value, expect_claimed: bool| async move {
            let t = T::new();
            setup_autopilot_board(&t, "app", 2).await;
            t.register(ME, Some(REPO), Some("main")).await;
            create_runner_device(&t, "runner-a", 8).await;

            let mut create_body = json!({
                "agent": ME,
                "board": "app",
                "title": format!("Revalidate {label}"),
                "auto": true,
            });
            if let (Some(dst), Some(src)) =
                (create_body.as_object_mut(), initial_fields.as_object())
            {
                for (k, v) in src {
                    dst.insert(k.clone(), v.clone());
                }
            }
            let created = t.ok("POST", "/v1/tasks", Some(ME), Some(create_body)).await;
            let tid = created["id"].as_str().unwrap().to_owned();

            let db = t.state.db();
            let prep = db
                .read(t.state.now(), t.state.settings(), |cx| {
                    crate::ops::dispatch::prepare_claim(cx, make_req("runner-a"))
                })
                .unwrap();

            if let Some(exp) = mutation.get("approved_expedite").and_then(Value::as_bool) {
                let user_bearer = format!("Bearer {}", t.user_token);
                let (s, v) = t
                    .send(
                        "POST",
                        &format!("/v1/tasks/{tid}/approved-expedite"),
                        &[
                            ("authorization", user_bearer.as_str()),
                            ("x-board-agent", ME),
                        ],
                        Some(json!({ "said": "Please update expedite.", "expedited": exp })),
                    )
                    .await;
                assert_eq!(s, 200, "{label}: approved-expedite failed: {v}");
            } else {
                let (s, v) = t.patch(ME, &tid, mutation).await;
                assert_eq!(s, 200, "{label}: patch failed: {v}");
            }

            let res = db
                .write(
                    || t.state.now(),
                    t.state.settings(),
                    |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prep),
                )
                .unwrap();
            if expect_claimed {
                assert_eq!(
                    res.claimed.len(),
                    1,
                    "{label}: expected grant to succeed: {res:?}"
                );
                assert_eq!(
                    t.count("SELECT COUNT(*) FROM runs WHERE origin = 'managed'"),
                    1,
                    "{label}: expected 1 managed run"
                );
            } else {
                assert!(
                    res.claimed.is_empty(),
                    "{label}: stale worker candidate must be rejected: {res:?}"
                );
                assert_eq!(
                    t.count("SELECT COUNT(*) FROM runs WHERE origin = 'managed'"),
                    0,
                    "{label}: no managed run should be created"
                );
            }
        };

    // 1. `expedited` toggled via `approved-expedite` (false -> true).
    prepare_and_commit_after_mutation(
        "expedited_set",
        json!({}),
        json!({ "approved_expedite": true }),
        false,
    )
    .await;

    // 2. `expedited` cleared via `approved-expedite` (true -> false).
    {
        let t = T::new();
        setup_autopilot_board(&t, "app", 2).await;
        t.register(ME, Some(REPO), Some("main")).await;
        create_runner_device(&t, "runner-a", 8).await;
        let tid = t.task(ME, "app", "Initially expedited").await;
        let user_bearer = format!("Bearer {}", t.user_token);
        let (s, v) = t
            .send(
                "POST",
                &format!("/v1/tasks/{tid}/approved-expedite"),
                &[
                    ("authorization", user_bearer.as_str()),
                    ("x-board-agent", ME),
                ],
                Some(json!({ "said": "Expedite this now.", "expedited": true })),
            )
            .await;
        assert_eq!(s, 200, "{v}");

        let db = t.state.db();
        let prep = db
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::dispatch::prepare_claim(cx, make_req("runner-a"))
            })
            .unwrap();
        let (s, v) = t
            .send(
                "POST",
                &format!("/v1/tasks/{tid}/approved-expedite"),
                &[
                    ("authorization", user_bearer.as_str()),
                    ("x-board-agent", ME),
                ],
                Some(json!({ "said": "Clear expedite.", "expedited": false })),
            )
            .await;
        assert_eq!(s, 200, "{v}");
        let res = db
            .write(
                || t.state.now(),
                t.state.settings(),
                |cx| crate::ops::dispatch::commit_claim(cx, "dispatch:runner-a", prep),
            )
            .unwrap();
        assert!(
            res.claimed.is_empty(),
            "clearing expedited mid-race must reject stale candidate: {res:?}"
        );
        assert_eq!(
            t.count("SELECT COUNT(*) FROM runs WHERE origin = 'managed'"),
            0
        );
    }

    // 3. `weight` changed (changes both `weight_tier` and computed `cost_units`).
    prepare_and_commit_after_mutation(
        "weight",
        json!({ "weight": "standard" }),
        json!({ "weight": "heavy" }),
        false,
    )
    .await;

    // 4. `resource_units` changed directly (changes computed `cost_units`).
    prepare_and_commit_after_mutation(
        "resource_units",
        json!({}),
        json!({ "resource_units": 3 }),
        false,
    )
    .await;

    // 5. `weight` changed while explicit `resource_units` stays unchanged (changes `weight_tier`
    //    for `weight=<tier>:PreferNoSchedule` soft taint scoring).
    prepare_and_commit_after_mutation(
        "weight_tier_with_fixed_units",
        json!({ "weight": "standard", "resource_units": 2 }),
        json!({ "weight": "heavy" }),
        false,
    )
    .await;

    // 6. `preferred_runner` changed (explicit -> explicit, default None/"acp" -> "t3", and
    //    explicit "t3" -> cleared default "acp").
    prepare_and_commit_after_mutation(
        "preferred_runner",
        json!({ "preferred_runner": "acp" }),
        json!({ "preferred_runner": "claude" }),
        false,
    )
    .await;
    prepare_and_commit_after_mutation(
        "preferred_runner_default_to_t3",
        json!({}),
        json!({ "preferred_runner": "t3" }),
        false,
    )
    .await;
    prepare_and_commit_after_mutation(
        "preferred_runner_t3_to_default",
        json!({ "preferred_runner": "t3" }),
        json!({ "preferred_runner": null }),
        false,
    )
    .await;

    // 7. `affinity` changed.
    prepare_and_commit_after_mutation(
        "affinity",
        json!({}),
        json!({ "affinity": { "prefer_device": "runner-b", "prefer_warm_repo": true } }),
        false,
    )
    .await;

    // 8. Negative control: non-scheduling metadata edit (`body`) bumps `version` but still grants.
    prepare_and_commit_after_mutation(
        "non_scheduling_body_edit",
        json!({}),
        json!({ "body": "Clarified implementation notes." }),
        true,
    )
    .await;
}

#[tokio::test]
async fn http_gzip_compression_negotiates_and_preserves_json_and_sse() {
    use std::io::Read as _;

    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use flate2::read::GzDecoder;
    use futures_util::StreamExt as _;
    use tower::ServiceExt as _;

    let t = T::new();
    t.board("app", &[REPO]).await;
    t.register(ME, Some(REPO), Some("main")).await;

    // Seed enough tasks with repetitive JSON content to make compression ratio unmistakable.
    let body_text =
        "Detailed task context explaining acceptance checks and verification steps. ".repeat(12);
    for idx in 0..12 {
        t.task_with(
            ME,
            json!({
                "board": "app",
                "title": format!("Compressed task #{idx}"),
                "body": format!("[{idx}] {body_text}"),
            }),
        )
        .await;
    }

    let auth = format!("Bearer {}", t.token);
    let uri = "/v1/tasks?board=app&limit=100";

    // 1. Without Accept-Encoding, response stays uncompressed JSON.
    let plain_resp = t
        .app
        .clone()
        .oneshot(
            Request::get(uri)
                .header(header::AUTHORIZATION, &auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(plain_resp.status(), StatusCode::OK);
    assert!(
        plain_resp.headers().get(header::CONTENT_ENCODING).is_none(),
        "plain request must not be gzip-encoded: {:?}",
        plain_resp.headers()
    );
    assert!(
        plain_resp.headers().get_all(header::VARY).iter().any(|v| v
            .to_str()
            .is_ok_and(|s| s.eq_ignore_ascii_case("accept-encoding"))),
        "compressible response must include Vary: accept-encoding: {:?}",
        plain_resp.headers()
    );
    let plain_bytes = axum::body::to_bytes(plain_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let plain_json: Value = serde_json::from_slice(&plain_bytes).unwrap();
    assert_eq!(plain_json.as_array().unwrap().len(), 12);

    // 2. With Accept-Encoding: gzip, response is gzip-compressed with exact payload parity.
    let gzip_resp = t
        .app
        .clone()
        .oneshot(
            Request::get(uri)
                .header(header::AUTHORIZATION, &auth)
                .header(header::ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gzip_resp.status(), StatusCode::OK);
    assert_eq!(
        gzip_resp
            .headers()
            .get(header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok()),
        Some("gzip")
    );
    assert!(
        gzip_resp
            .headers()
            .get(board_proto::VERSION_HEADER)
            .is_some(),
        "compressed response must retain build headers"
    );
    assert!(
        gzip_resp.headers().get_all(header::VARY).iter().any(|v| v
            .to_str()
            .is_ok_and(|s| s.eq_ignore_ascii_case("accept-encoding"))),
        "compressed response must include Vary: accept-encoding"
    );
    let compressed_bytes = axum::body::to_bytes(gzip_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(
        compressed_bytes.len() * 2 < plain_bytes.len(),
        "expected >2x gzip compression on /v1/tasks (compressed={} bytes, plain={} bytes)",
        compressed_bytes.len(),
        plain_bytes.len()
    );
    let mut decoded_bytes = Vec::new();
    GzDecoder::new(&compressed_bytes[..])
        .read_to_end(&mut decoded_bytes)
        .expect("valid gzip stream");
    assert_eq!(decoded_bytes, plain_bytes.as_ref());
    let decoded_json: Value = serde_json::from_slice(&decoded_bytes).unwrap();
    assert_eq!(decoded_json, plain_json);

    // 3. Explicit Accept-Encoding: identity stays uncompressed.
    let identity_resp = t
        .app
        .clone()
        .oneshot(
            Request::get(uri)
                .header(header::AUTHORIZATION, &auth)
                .header(header::ACCEPT_ENCODING, "identity")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(identity_resp.status(), StatusCode::OK);
    assert!(
        identity_resp
            .headers()
            .get(header::CONTENT_ENCODING)
            .is_none()
    );
    let identity_bytes = axum::body::to_bytes(identity_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(identity_bytes, plain_bytes);

    // 4. SSE event streams stay uncompressed even when the client sends Accept-Encoding: gzip.
    let sse_resp = t
        .app
        .clone()
        .oneshot(
            Request::get("/v1/events?since=0")
                .header(header::AUTHORIZATION, &auth)
                .header(header::ACCEPT, "text/event-stream")
                .header(header::ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    assert!(
        sse_resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("text/event-stream"))
    );
    assert!(
        sse_resp.headers().get(header::CONTENT_ENCODING).is_none(),
        "SSE stream must not be compressed: {:?}",
        sse_resp.headers()
    );
    let mut sse_body = sse_resp.into_body().into_data_stream();
    let first_chunk = tokio::time::timeout(Duration::from_secs(5), sse_body.next())
        .await
        .expect("SSE event arrives promptly without compression buffering")
        .expect("SSE stream yields data")
        .unwrap();
    let chunk_text = std::str::from_utf8(&first_chunk).expect("uncompressed UTF-8 SSE frame");
    assert!(
        chunk_text.contains("data:"),
        "unexpected SSE chunk: {chunk_text}"
    );
    t.state.shutdown();
}
