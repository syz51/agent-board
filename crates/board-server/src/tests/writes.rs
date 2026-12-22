//! Bounded write queue, cancellation, overload shedding (503 + `Retry-After`), and SQLite
//! `PRAGMA cache_size` configuration.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use axum::http::StatusCode;
use serde_json::json;

use super::{REPO, T};
use crate::db::{DEFAULT_READER_CACHE_KIB, DEFAULT_WRITER_CACHE_KIB, Db, open_read_only};
use crate::state::OVERLOAD_RETRY_AFTER_SECS;

const ME: &str = "t3:me";

async fn wait_for_permits(t: &T, expected_queue: usize) {
    for _ in 0..500 {
        if t.state.write_queue_available_permits() == expected_queue {
            return;
        }
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!(
        "timed out waiting for write_queue_available_permits == {expected_queue}; got {}",
        t.state.write_queue_available_permits()
    );
}

#[tokio::test]
async fn sqlite_cache_size_uses_configured_defaults_and_overrides() {
    let t = T::new();
    let writer_cache: i64 = t
        .state
        .write(|cx| Ok(cx.db.pragma_query_value(None, "cache_size", |r| r.get(0))?))
        .await
        .unwrap();
    let reader_cache: i64 = t
        .state
        .read(|cx| Ok(cx.db.pragma_query_value(None, "cache_size", |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(writer_cache, -i64::from(DEFAULT_WRITER_CACHE_KIB));
    assert_eq!(reader_cache, -i64::from(DEFAULT_READER_CACHE_KIB));
    assert!(
        writer_cache <= -16_384,
        "writer cache should be at least 16 MiB, got {writer_cache}"
    );

    let custom = T::with(|cfg| {
        cfg.defaults.sqlite_writer_cache_kib = 16_384;
        cfg.defaults.sqlite_reader_cache_kib = 4_096;
    });
    let custom_writer: i64 = custom
        .state
        .write(|cx| Ok(cx.db.pragma_query_value(None, "cache_size", |r| r.get(0))?))
        .await
        .unwrap();
    let custom_reader: i64 = custom
        .state
        .read(|cx| Ok(cx.db.pragma_query_value(None, "cache_size", |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(custom_writer, -16_384);
    assert_eq!(custom_reader, -4_096);

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("board.db");
    let _db = Db::open(&path).unwrap();
    let ro = open_read_only(&path).unwrap();
    let ro_cache: i64 = ro
        .pragma_query_value(None, "cache_size", |r| r.get(0))
        .unwrap();
    assert_eq!(ro_cache, -i64::from(DEFAULT_READER_CACHE_KIB));
}

#[tokio::test]
async fn write_queue_rejects_excess_waiters_with_503_and_retry_after() {
    let t = T::with(|cfg| {
        cfg.defaults.max_write_waiters = 1;
        cfg.defaults.write_queue_timeout_secs = 0;
    });
    t.board("app", &[REPO]).await;
    t.register(ME, Some(REPO), Some("main")).await;

    // 1. Occupy the single active writer slot through `AppState::write`.
    let (held, wait_held) = tokio::sync::oneshot::channel();
    let (release, wait_release) = mpsc::channel::<()>();
    let state_active = t.state.clone();
    let active = tokio::spawn(async move {
        state_active
            .write(move |_cx| {
                held.send(()).unwrap();
                wait_release
                    .recv()
                    .map_err(|e| crate::Error::Internal(e.to_string()))?;
                Ok(())
            })
            .await
    });
    wait_held.await.unwrap();
    assert_eq!(t.state.write_turn_available_permits(), 0);
    assert_eq!(t.state.write_queue_available_permits(), 1);

    // 2. Fill the 1 allowed queued waiter slot via HTTP POST /v1/tasks.
    let bearer = format!("Bearer {}", t.token);
    let queued_req = {
        let app = t.app.clone();
        let bearer = bearer.clone();
        tokio::spawn(async move {
            let req = axum::http::Request::builder()
                .method("POST")
                .uri("/v1/tasks")
                .header("authorization", bearer)
                .header("x-board-agent", ME)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    json!({ "agent": ME, "board": "app", "title": "Queued task" }).to_string(),
                ))
                .unwrap();
            let resp = tower::ServiceExt::oneshot(app, req).await.unwrap();
            resp.status()
        })
    };
    wait_for_permits(&t, 0).await;

    // 3. A 3rd write immediately sheds load with 503 + Retry-After and JSON ApiError.
    let headers = [("authorization", bearer.as_str()), ("x-board-agent", ME)];
    let (status, resp_headers, body) = t
        .send_raw(
            "POST",
            "/v1/tasks",
            &headers,
            Some(json!({ "agent": ME, "board": "app", "title": "Rejected task" })),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(
        resp_headers
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some(OVERLOAD_RETRY_AFTER_SECS.to_string().as_str())
    );
    assert_eq!(body["code"], json!("internal"), "{body}");
    assert!(body["next"].as_str().unwrap().contains("retry"), "{body}");

    // 4. `read_then_write` (own snapshot) also enforces the bounded write queue.
    let (snap_status, snap_headers, snap_body) = t
        .send_raw("GET", "/v1/snapshot?kind=full", &headers, None)
        .await;
    assert_eq!(snap_status, StatusCode::SERVICE_UNAVAILABLE, "{snap_body}");
    assert_eq!(
        snap_headers
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some(OVERLOAD_RETRY_AFTER_SECS.to_string().as_str())
    );

    // 5. Release active writer: queued task succeeds, rejected task was never created, and
    //    `record_errors` did not write api_errors rows for the 503s.
    release.send(()).unwrap();
    active.await.unwrap().unwrap();
    assert_eq!(queued_req.await.unwrap(), StatusCode::OK);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM tasks WHERE title = 'Queued task'"),
        1
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM tasks WHERE title = 'Rejected task'"),
        0
    );
    assert_eq!(t.count("SELECT COUNT(*) FROM api_errors"), 0);
}

#[tokio::test]
async fn cancelled_write_waiter_skips_execution_and_frees_queue_slot() {
    let t = T::with(|cfg| {
        cfg.defaults.max_write_waiters = 1;
        cfg.defaults.write_queue_timeout_secs = 0;
    });

    // Occupy the active writer slot.
    let (held, wait_held) = tokio::sync::oneshot::channel();
    let (release, wait_release) = mpsc::channel::<()>();
    let state_active = t.state.clone();
    let active = tokio::spawn(async move {
        state_active
            .write(move |_cx| {
                held.send(()).unwrap();
                wait_release
                    .recv()
                    .map_err(|e| crate::Error::Internal(e.to_string()))?;
                Ok(())
            })
            .await
    });
    wait_held.await.unwrap();

    // Start a queued write that would bump `cancelled_runs` if it ever executed.
    let cancelled_runs = Arc::new(AtomicUsize::new(0));
    let cancelled_runs_clone = Arc::clone(&cancelled_runs);
    let state_cancelled = t.state.clone();
    let queued = tokio::spawn(async move {
        state_cancelled
            .write(move |_cx| {
                cancelled_runs_clone.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .await
    });
    wait_for_permits(&t, 0).await;

    // Queue is full: another write fails immediately with Overloaded.
    let err = t.state.write(|_cx| Ok(())).await.unwrap_err();
    assert!(matches!(err, crate::Error::Overloaded { .. }), "{err:?}");

    // Abort/drop the queued waiter (simulating client disconnect): slot frees immediately.
    queued.abort();
    let _ = queued.await;
    wait_for_permits(&t, 1).await;

    // A replacement waiter can now take the freed slot.
    let replacement_runs = Arc::new(AtomicUsize::new(0));
    let replacement_clone = Arc::clone(&replacement_runs);
    let state_replacement = t.state.clone();
    let replacement = tokio::spawn(async move {
        state_replacement
            .write(move |_cx| {
                replacement_clone.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .await
    });
    wait_for_permits(&t, 0).await;

    // Release active writer: replacement executes once; cancelled waiter never ran.
    release.send(()).unwrap();
    active.await.unwrap().unwrap();
    replacement.await.unwrap().unwrap();
    assert_eq!(cancelled_runs.load(Ordering::SeqCst), 0);
    assert_eq!(replacement_runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn write_queue_timeout_rejects_stalled_waiter_without_running_closure() {
    let t = T::with(|cfg| {
        cfg.defaults.max_write_waiters = 2;
        cfg.defaults.write_queue_timeout_secs = 1;
    });

    let (held, wait_held) = tokio::sync::oneshot::channel();
    let (release, wait_release) = mpsc::channel::<()>();
    let state_active = t.state.clone();
    let active = tokio::spawn(async move {
        state_active
            .write(move |_cx| {
                held.send(()).unwrap();
                wait_release
                    .recv()
                    .map_err(|e| crate::Error::Internal(e.to_string()))?;
                Ok(())
            })
            .await
    });
    wait_held.await.unwrap();

    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = Arc::clone(&ran);
    let err = t
        .state
        .write(move |_cx| {
            ran_clone.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .await
        .unwrap_err();
    assert!(
        matches!(err, crate::Error::Overloaded { retry_after_secs, .. } if retry_after_secs == OVERLOAD_RETRY_AFTER_SECS),
        "expected Overloaded 503 on timeout, got {err:?}"
    );
    assert_eq!(t.state.write_queue_available_permits(), 2);

    release.send(()).unwrap();
    active.await.unwrap().unwrap();
    assert_eq!(ran.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn cancelled_write_blocked_on_writer_mutex_skips_closure() {
    let t = T::with(|cfg| {
        cfg.defaults.max_write_waiters = 2;
        cfg.defaults.write_queue_timeout_secs = 0;
    });

    // Hold `Db.writer` mutex directly (simulating a stall reached after `write_turn` was acquired).
    let (held, wait_held) = mpsc::channel();
    let (release, wait_release) = mpsc::channel::<()>();
    let db = t.state.db().clone();
    let settings = t.state.settings().clone();
    let now = t.state.now();
    let direct_holder = thread::spawn(move || {
        db.write(
            || now,
            &settings,
            |_cx| {
                held.send(()).unwrap();
                wait_release
                    .recv()
                    .map_err(|e| crate::Error::Internal(e.to_string()))?;
                Ok(())
            },
        )
    });
    wait_held.recv().unwrap();

    // This call acquires `write_turn` and enters `spawn_blocking`, then blocks on `Db.writer`.
    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = Arc::clone(&ran);
    let state_write = t.state.clone();
    let in_flight = tokio::spawn(async move {
        state_write
            .write(move |_cx| {
                ran_clone.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .await
    });
    // Wait until `in_flight` holds `write_turn` (entered `spawn_blocking`).
    for _ in 0..500 {
        if t.state.write_turn_available_permits() == 0 {
            break;
        }
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(t.state.write_turn_available_permits(), 0);

    // Abort the caller while its blocking thread is still waiting on `Db.writer`.
    in_flight.abort();
    let _ = in_flight.await;

    // Release `Db.writer`: `write_if_not_cancelled` sees `cancelled == true` and skips `f`.
    release.send(()).unwrap();
    direct_holder.join().unwrap().unwrap();
    // Wait for the blocking task to drop its `write_turn` permit.
    for _ in 0..500 {
        if t.state.write_turn_available_permits() == 1 {
            break;
        }
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(t.state.write_turn_available_permits(), 1);
    assert_eq!(ran.load(Ordering::SeqCst), 0);
}
