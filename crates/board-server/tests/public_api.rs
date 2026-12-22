//! The library as the `board` binary uses it: a database file, `create_device`, `app` and
//! `backup`.

use std::io::Write as _;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use board_server::{
    AppState, Db, ServerConfig, SystemClock, app, backup, backup_lock_path, backup_with_timeout,
    create_device,
};
use serde_json::{Value, json};
use tower::ServiceExt;

const TABLES: [&str; 6] = [
    "devices",
    "agents",
    "boards",
    "tasks",
    "events",
    "board_members",
];

async fn call(router: &axum::Router, token: &str, method: &str, path: &str, body: Value) -> Value {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("x-board-agent", "t3:alpha")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(status.is_success(), "{method} {path}: {status} {value}");
    value
}

fn counts(path: &std::path::Path) -> Vec<i64> {
    let conn = rusqlite::Connection::open(path).unwrap();
    TABLES
        .iter()
        .map(|table| {
            conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                .unwrap()
        })
        .collect()
}

#[tokio::test]
async fn a_file_database_serves_and_backs_up() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let token = create_device(&db_path, &"mac".parse().unwrap(), false).unwrap();
    assert_eq!(token.len(), 64);
    assert!(create_device(&db_path, &"mac".parse().unwrap(), false).is_err());

    let config = ServerConfig::new(&db_path);
    let state = AppState::new(Db::open(&db_path).unwrap(), &config, Arc::new(SystemClock));
    let router = app(state.clone());
    call(&router, &token, "POST", "/v1/agents", json!({
        "id": "t3:alpha", "runtime": "claude", "device": "mac", "repo": "github.com/example/app",
    }))
    .await;
    call(
        &router,
        &token,
        "POST",
        "/v1/boards",
        json!({
            "slug": "factory", "title": "Factory", "repos": ["github.com/example/app"],
        }),
    )
    .await;
    for title in ["First", "Second", "Third"] {
        call(
            &router,
            &token,
            "POST",
            "/v1/tasks",
            json!({
                "agent": "t3:alpha", "board": "factory", "title": title,
            }),
        )
        .await;
    }

    let out = dir.path().join("backup.db");
    backup(&db_path, &out).unwrap();
    let live = counts(&db_path);
    assert_eq!(live[..4], [1, 1, 1, 3]);
    assert_eq!(counts(&out), live);
    let error = backup(&db_path, &out).unwrap_err();
    assert!(error.to_string().contains("already exists"), "{error}");
    let missing = dir.path().join("missing.db");
    let error = backup(&missing, &dir.path().join("other.db")).unwrap_err();
    assert!(
        error.to_string().contains("is not a database file"),
        "{error}"
    );
    assert!(
        !missing.exists(),
        "the backup created the database it was asked to copy"
    );

    // The backup opens as a board database and serves the same tasks.
    drop(router);
    state.shutdown();
    let restored = AppState::new(Db::open(&out).unwrap(), &config, Arc::new(SystemClock));
    let tasks = call(
        &app(restored),
        &token,
        "GET",
        "/v1/tasks?board=factory",
        json!(null),
    )
    .await;
    let titles: Vec<&str> = tasks
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["title"].as_str().unwrap())
        .collect();
    assert_eq!(titles, ["First", "Second", "Third"]);
}

#[test]
fn backup_serializes_concurrent_calls_and_releases_lock_on_failure() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    create_device(&db_path, &"mac".parse().unwrap(), false).unwrap();

    // Hold the advisory lock as another process would while running VACUUM INTO.
    let lock_path = backup_lock_path(&db_path);
    let mut held = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .unwrap();
    held.try_lock().unwrap();
    held.set_len(0).unwrap();
    writeln!(held, "999999").unwrap();
    held.flush().unwrap();

    // 1. Bounded wait times out cleanly with lock path, holder pid and recovery hint.
    let timed_out = dir.path().join("timed-out.db");
    let err = backup_with_timeout(&db_path, &timed_out, Duration::from_millis(60)).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("timed out"), "{msg}");
    assert!(msg.contains(&lock_path.display().to_string()), "{msg}");
    assert!(msg.contains("pid 999999"), "{msg}");
    assert!(msg.contains("--lock-timeout"), "{msg}");
    assert!(!timed_out.exists(), "timed-out backup wrote output file");

    // 2. A concurrent backup waits until the lock is released, then completes cleanly.
    let serialized = dir.path().join("serialized.db");
    let db_clone = db_path.clone();
    let out_clone = serialized.clone();
    let waiter = std::thread::spawn(move || {
        backup_with_timeout(&db_clone, &out_clone, Duration::from_secs(5))
    });
    std::thread::sleep(Duration::from_millis(120));
    assert!(
        !serialized.exists(),
        "backup ran while the lock was still held"
    );
    drop(held);
    waiter.join().unwrap().unwrap();
    assert_eq!(counts(&serialized), counts(&db_path));

    // 3. A backup that fails after taking the lock releases it immediately.
    let bad_out = dir.path().join("no-such-dir").join("fail.db");
    assert!(backup_with_timeout(&db_path, &bad_out, Duration::ZERO).is_err());
    let after_fail = dir.path().join("after-fail.db");
    backup_with_timeout(&db_path, &after_fail, Duration::ZERO).unwrap();
    assert_eq!(counts(&after_fail), counts(&db_path));

    // 4. Waiting on a path that the previous holder created reports "already exists".
    let held_again = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .unwrap();
    held_again.try_lock().unwrap();
    let raced = dir.path().join("raced.db");
    let db_clone = db_path.clone();
    let raced_clone = raced.clone();
    let waiter = std::thread::spawn(move || {
        backup_with_timeout(&db_clone, &raced_clone, Duration::from_secs(5))
    });
    std::thread::sleep(Duration::from_millis(80));
    std::fs::write(&raced, b"already-created").unwrap();
    drop(held_again);
    let err = waiter.join().unwrap().unwrap_err();
    assert!(err.to_string().contains("already exists"), "{err}");
}
