//! End to end: the real binary as server (`board serve`), host admin (`board admin`) and
//! client (`board login`, `board add`, `board ls`) against one database.

mod common;

use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use common::*;
use serde_json::Value;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for_port(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(Instant::now() < deadline, "server did not start listening");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn serve_admin_and_client_work_together() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("board.db");
    let db_arg = db.to_str().unwrap();
    let cwd = dir.path().join("work");
    std::fs::create_dir_all(&cwd).unwrap();
    let home = dir.path().join("board-home");
    std::fs::create_dir_all(&home).unwrap();

    // Host admin: create device tokens before the server runs.
    let out = board(
        &home,
        &cwd,
        &[],
        &["admin", "device", DEVICE, "--db", db_arg],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let token = stdout(&out).trim().to_owned();
    assert!(token.len() >= 32, "token looks too short");
    assert!(stderr(&out).contains("shown once"));
    let again = board(
        &home,
        &cwd,
        &[],
        &["admin", "device", DEVICE, "--db", db_arg],
        "",
    );
    assert_eq!(
        again.status.code(),
        Some(1),
        "a live device name is refused"
    );
    let out = board(
        &home,
        &cwd,
        &[],
        &["admin", "device", "phone", "--user", "--db", db_arg],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let user_token = stdout(&out).trim().to_owned();

    let port = free_port();
    let config = dir.path().join("server.toml");
    std::fs::write(
        &config,
        format!("db = {db_arg:?}\nlisten = \"127.0.0.1:{port}\"\n"),
    )
    .unwrap();
    let server = Server(
        Command::new(env!("CARGO_BIN_EXE_board"))
            .args(["serve", "--config", config.to_str().unwrap()])
            .env("BOARD_LOG", "warn")
            .env_remove("BOARD_TELEGRAM_TOKEN")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    wait_for_port(port);
    let url = format!("http://127.0.0.1:{port}");

    // Client: log in with the token from stdin, then use the board.
    let mut login = Command::new(env!("CARGO_BIN_EXE_board"));
    login
        .args(["login", "--server", &url, "--device", DEVICE])
        .env("BOARD_HOME", &home)
        .env("BOARD_KEYCHAIN", "0")
        .env_remove("BOARD_TOKEN");
    let out = run_with_stdin(login, &format!("{token}\n"));
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(!stdout(&out).contains(&token) && !stderr(&out).contains(&token));

    let client = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_board"));
        command
            .args(args)
            .current_dir(&cwd)
            .env("BOARD_HOME", &home)
            .env("BOARD_KEYCHAIN", "0")
            .env_remove("BOARD_TOKEN")
            .env_remove("ORCA_AGENT_SESSION_ID")
            .env_remove("CLAUDE_CODE_SESSION_ID")
            .env_remove("OPENCODE_SESSION_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .env_remove("BOARD_AGENT")
            .env("T3CODE_THREAD_ID", "thread-e2e");
        detached(&command, "")
    };
    let out = client(&["board", "create", "e2e", "--title", "End to end"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let out = client(&["add", "First task", "--board", "e2e"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let out = client(&["claim", "e2e-1"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let out = client(&["ls", "--board", "e2e", "--json"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let tasks: Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(tasks[0]["id"], "e2e-1");
    assert_eq!(tasks[0]["status"], "doing");
    assert_eq!(tasks[0]["owner"], "t3:thread-e2e");
    // Claiming its own task in review resumes it, with the claim's note count.
    let out = client(&["update", "e2e-1", "--status", "review"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let out = client(&["note", "e2e-1", "PR opened"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let out = client(&["claim", "e2e-1"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.contains("claimed e2e-1 doing") && text.contains("1 note on e2e-1"),
        "{text}"
    );

    // The web view (or its placeholder) is served outside /v1.
    let mut web = TcpStream::connect(("127.0.0.1", port)).unwrap();
    use std::io::{Read as _, Write as _};
    web.write_all(b"GET /boards/e2e HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    web.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("agent-board"));

    // A temporary board: marked at creation; deleted only once closed, only by the user.
    let user_home = dir.path().join("user-home");
    std::fs::create_dir_all(&user_home).unwrap();
    let mut login = Command::new(env!("CARGO_BIN_EXE_board"));
    login
        .args(["login", "--server", &url, "--device", "phone"])
        .env("BOARD_HOME", &user_home)
        .env("BOARD_KEYCHAIN", "0")
        .env_remove("BOARD_TOKEN");
    let out = run_with_stdin(login, &format!("{user_token}\n"));
    assert!(out.status.success(), "{}", stderr(&out));
    let user = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_board"));
        command
            .args(args)
            .current_dir(&cwd)
            .env("BOARD_HOME", &user_home)
            .env("BOARD_KEYCHAIN", "0")
            .env_remove("BOARD_TOKEN")
            .env_remove("ORCA_AGENT_SESSION_ID")
            .env_remove("CLAUDE_CODE_SESSION_ID")
            .env_remove("OPENCODE_SESSION_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .env_remove("BOARD_AGENT")
            .env_remove("T3CODE_THREAD_ID");
        detached(&command, "")
    };
    let out = client(&[
        "board",
        "create",
        "scratch",
        "--title",
        "Scratch",
        "--temporary",
        "--json",
    ]);
    assert!(out.status.success(), "{}", stderr(&out));
    let created: Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(created["temporary"], true);
    let out = client(&["board", "delete", "scratch"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("only the user"), "{}", stderr(&out));
    let out = user(&["board", "delete", "scratch"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("close it first"), "{}", stderr(&out));
    let out = client(&["board", "update", "scratch", "--status", "closed"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let out = user(&["board", "delete", "scratch"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out).trim(), "deleted scratch");
    let out = client(&["boards", "--json"]);
    let boards: Value = serde_json::from_str(&stdout(&out)).unwrap();
    let slugs: Vec<&str> = boards
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["slug"].as_str().unwrap())
        .collect();
    assert_eq!(slugs, ["e2e"]);

    // Host admin: a consistent backup while the server runs; never over an existing file.
    let backup = dir.path().join("backup.db");
    let backup_arg = backup.to_str().unwrap();
    let out = board(
        &home,
        &cwd,
        &[],
        &["admin", "backup", "--db", db_arg, "--out", backup_arg],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(std::fs::metadata(&backup).unwrap().len() > 0);
    let out = board(
        &home,
        &cwd,
        &[],
        &["admin", "backup", "--db", db_arg, "--out", backup_arg],
        "",
    );
    assert_eq!(out.status.code(), Some(1));

    // SIGTERM shuts the server down cleanly.
    let mut server = server;
    let pid = server.0.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let status = server.0.wait().unwrap();
    assert!(status.success(), "server exit: {status:?}");
}

#[test]
fn serve_reports_a_missing_config() {
    let dir = tempfile::tempdir().unwrap();
    let out = board(
        dir.path(),
        dir.path(),
        &[],
        &[
            "serve",
            "--config",
            dir.path().join("nope.toml").to_str().unwrap(),
        ],
        "",
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("nope.toml"), "{}", stderr(&out));
}

fn run_with_stdin(mut command: Command, stdin: &str) -> std::process::Output {
    use std::io::Write as _;
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn admin_telegram_pair_prints_a_one_time_code() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("board.db");
    let db_arg = db.to_str().unwrap();
    let home = dir.path().join("board-home");
    std::fs::create_dir_all(&home).unwrap();
    let pair = |args: &[&str]| {
        let mut all = vec!["admin", "telegram-pair", "--db", db_arg];
        all.extend(args);
        board(&home, dir.path(), &[], &all, "")
    };
    let out = pair(&[]);
    assert!(out.status.success(), "{}", stderr(&out));
    let code = stdout(&out).trim().to_owned();
    assert_eq!(code.len(), 12);
    assert!(
        code.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    );
    assert!(stderr(&out).contains(&format!("/start {code}")));
    // Only its hash is stored.
    let stored = std::fs::read(&db).unwrap();
    assert!(!stored.windows(code.len()).any(|w| w == code.as_bytes()));
    // Another code may be created while no chat is paired.
    let out = pair(&["--replace"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_ne!(stdout(&out).trim(), code);
}

#[test]
fn admin_backup_serializes_across_processes_and_releases_lock_on_exit() {
    use std::io::Write as _;

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("board.db");
    let db_arg = db.to_str().unwrap();
    let home = dir.path().join("board-home");
    std::fs::create_dir_all(&home).unwrap();

    // Initialize a real board database.
    let out = board(
        &home,
        dir.path(),
        &[],
        &["admin", "device", DEVICE, "--db", db_arg],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));

    // Hold the advisory lock from this process while spawning `board admin backup`.
    let lock_path = board_server::backup_lock_path(&db);
    let mut held = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .unwrap();
    held.try_lock().unwrap();
    held.set_len(0).unwrap();
    writeln!(held, "{}", std::process::id()).unwrap();
    held.flush().unwrap();

    // --lock-timeout 0 fails immediately with a clear error naming the lock and holder.
    let immediate = dir.path().join("immediate.db");
    let out = board(
        &home,
        dir.path(),
        &[],
        &[
            "admin",
            "backup",
            "--db",
            db_arg,
            "--out",
            immediate.to_str().unwrap(),
            "--lock-timeout",
            "0",
        ],
        "",
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("timed out"), "{}", stderr(&out));
    assert!(
        stderr(&out).contains(&format!("pid {}", std::process::id())),
        "{}",
        stderr(&out)
    );
    assert!(!immediate.exists());

    // A second OS process waits while the lock is held, then writes the backup once released.
    let waited = dir.path().join("waited.db");
    let mut child = Command::new(env!("CARGO_BIN_EXE_board"))
        .args([
            "admin",
            "backup",
            "--db",
            db_arg,
            "--out",
            waited.to_str().unwrap(),
            "--lock-timeout",
            "5s",
        ])
        .env("BOARD_HOME", &home)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(150));
    assert!(
        child.try_wait().unwrap().is_none(),
        "backup child exited while lock was still held"
    );
    assert!(!waited.exists());
    drop(held);

    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(std::fs::metadata(&waited).unwrap().len() > 0);

    // A failing backup process releases the lock cleanly on exit.
    let bad = dir.path().join("missing-dir").join("fail.db");
    let out = board(
        &home,
        dir.path(),
        &[],
        &[
            "admin",
            "backup",
            "--db",
            db_arg,
            "--out",
            bad.to_str().unwrap(),
            "--lock-timeout",
            "0",
        ],
        "",
    );
    assert_eq!(out.status.code(), Some(1));

    let after_fail = dir.path().join("after-fail.db");
    let out = board(
        &home,
        dir.path(),
        &[],
        &[
            "admin",
            "backup",
            "--db",
            db_arg,
            "--out",
            after_fail.to_str().unwrap(),
            "--lock-timeout",
            "0",
        ],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(std::fs::metadata(&after_fail).unwrap().len() > 0);
}

#[test]
fn board_add_and_update_reject_control_and_no_schedule_device_requires() {
    use std::io::{Read as _, Write as _};

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("board.db");
    let db_arg = db.to_str().unwrap();
    let cwd = dir.path().join("work");
    std::fs::create_dir_all(&cwd).unwrap();
    let home = dir.path().join("board-home");
    std::fs::create_dir_all(&home).unwrap();

    let out = board(
        &home,
        &cwd,
        &[],
        &["admin", "device", DEVICE, "--db", db_arg],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let token = stdout(&out).trim().to_owned();

    let out = board(
        &home,
        &cwd,
        &[],
        &["admin", "device", "board-host", "--db", db_arg],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));

    let out = board(
        &home,
        &cwd,
        &[],
        &["admin", "device", "phone", "--user", "--db", db_arg],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let user_token = stdout(&out).trim().to_owned();

    let port = free_port();
    let config = dir.path().join("server.toml");
    std::fs::write(
        &config,
        format!("db = {db_arg:?}\nlisten = \"127.0.0.1:{port}\"\n"),
    )
    .unwrap();
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_board"))
            .args(["serve", "--config", config.to_str().unwrap()])
            .env("BOARD_LOG", "warn")
            .env_remove("BOARD_TELEGRAM_TOKEN")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    wait_for_port(port);
    let url = format!("http://127.0.0.1:{port}");

    // Mark `board-host` as a control device with `role=control:no_schedule`.
    let patch_body =
        r#"{"role":"control","taints":[{"key":"role","value":"control","effect":"no_schedule"}]}"#;
    let mut conn = TcpStream::connect(("127.0.0.1", port)).unwrap();
    write!(
        conn,
        "PATCH /v1/admin/devices/board-host HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {user_token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{patch_body}",
        patch_body.len()
    )
    .unwrap();
    let mut resp = String::new();
    conn.read_to_string(&mut resp).unwrap();
    assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");

    let mut login = Command::new(env!("CARGO_BIN_EXE_board"));
    login
        .args(["login", "--server", &url, "--device", DEVICE])
        .env("BOARD_HOME", &home)
        .env("BOARD_KEYCHAIN", "0")
        .env_remove("BOARD_TOKEN");
    let out = run_with_stdin(login, &format!("{token}\n"));
    assert!(out.status.success(), "{}", stderr(&out));

    let client = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_board"));
        command
            .args(args)
            .current_dir(&cwd)
            .env("BOARD_HOME", &home)
            .env("BOARD_KEYCHAIN", "0")
            .env_remove("BOARD_TOKEN")
            .env_remove("ORCA_AGENT_SESSION_ID")
            .env_remove("CLAUDE_CODE_SESSION_ID")
            .env_remove("OPENCODE_SESSION_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .env_remove("BOARD_AGENT")
            .env("T3CODE_THREAD_ID", "thread-e2e");
        detached(&command, "")
    };

    let out = client(&["board", "create", "ops", "--title", "Ops", "--autopilot"]);
    assert!(out.status.success(), "{}", stderr(&out));

    // `board add` rejects requires device:board-host on an auto task.
    let out = client(&[
        "add",
        "Clean board-host db",
        "--board",
        "ops",
        "--requires",
        "device:board-host",
    ]);
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("control device board-host (role=control:no_schedule)")
            && stderr(&out).contains("omit device:board-host"),
        "{}",
        stderr(&out)
    );

    // `board add` allows requires device:board-host when --auto false.
    let out = client(&[
        "add",
        "Manual control-host check",
        "--board",
        "ops",
        "--auto",
        "false",
        "--requires",
        "device:board-host",
    ]);
    assert!(out.status.success(), "{}", stderr(&out));

    // `board update --auto true` rejects while requires device:board-host is still set.
    let out = client(&["update", "ops-1", "--auto", "true"]);
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("control device board-host (role=control:no_schedule)"),
        "{}",
        stderr(&out)
    );

    // Clearing requires alongside --auto true succeeds.
    let out = client(&["update", "ops-1", "--clear-requires", "--auto", "true"]);
    assert!(out.status.success(), "{}", stderr(&out));

    // `board update --requires device:board-host` rejects on an auto task.
    let out = client(&["update", "ops-1", "--requires", "device:board-host"]);
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("control device board-host (role=control:no_schedule)"),
        "{}",
        stderr(&out)
    );

    // Targeting a normal runner device succeeds on an auto task.
    let out = client(&[
        "add",
        "Run on runner",
        "--board",
        "ops",
        "--requires",
        &format!("device:{DEVICE}"),
    ]);
    assert!(out.status.success(), "{}", stderr(&out));
}
