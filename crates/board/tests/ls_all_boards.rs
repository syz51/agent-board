//! CLI integration tests for `board ls --all-boards`.

mod common;

use common::*;

#[test]
fn ls_all_boards_queries_every_board_and_refuses_board_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let t1 = task_fixture("factory-12", "Worktree cleanup");
    let t2 = task_fixture("docs-7", "Worktree guide");
    stub.on("GET /v1/tasks", [t1, t2]);
    let home = home_for(dir.path(), &stub.url);
    let cwd = dir.path().join("work");
    std::fs::create_dir_all(&cwd).unwrap();

    // `--json --all-boards --search <words>` sends no `board` filter and returns tasks from
    // multiple boards as a JSON array.
    let out = board(
        &home,
        &cwd,
        &[],
        &["ls", "--json", "--all-boards", "--search", "worktree"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let reqs = stub.requests_to("GET /v1/tasks");
    assert_eq!(reqs.len(), 1);
    let q = reqs[0].query_pairs();
    assert!(!q.contains_key("board"), "unexpected board filter: {q:?}");
    assert_eq!(q.get("q").map(String::as_str), Some("worktree"));

    let listed: Vec<serde_json::Value> = serde_json::from_str(&stdout(&out)).unwrap();
    let boards: Vec<&str> = listed
        .iter()
        .map(|t| t["board"].as_str().unwrap())
        .collect();
    assert_eq!(boards, vec!["factory", "docs"]);

    // Text mode with `--all-boards --search` states the searched scope apart from matched boards.
    let text_out = board(
        &home,
        &cwd,
        &[],
        &["ls", "--all-boards", "--search", "worktree"],
        "",
    );
    assert!(text_out.status.success(), "{}", stderr(&text_out));
    assert!(
        stdout(&text_out).contains(
            "searched: all boards; matched boards: docs, factory; name a board to narrow it"
        ),
        "{}",
        stdout(&text_out)
    );

    // Combining `--all-boards` with `--board` or positional `<BOARD>` is refused locally before
    // any request is sent, naming the conflict.
    let before = stub.requests_to("GET /v1/tasks").len();
    for (args, expected) in [
        (&["ls", "--all-boards", "--board", "factory"][..], "--board"),
        (
            &["ls", "--json", "--all-boards", "--board", "factory"][..],
            "--board",
        ),
        (&["ls", "--all-boards", "factory"][..], "a board argument"),
    ] {
        let refused = board(&home, &cwd, &[], args, "");
        assert!(!refused.status.success(), "{args:?} should fail");
        assert!(
            stdout(&refused).is_empty(),
            "{args:?}: {}",
            stdout(&refused)
        );
        let err = stderr(&refused);
        assert!(
            err.contains(expected)
                && err.contains("--all-boards")
                && err.contains("name different lists"),
            "{args:?}: {err}"
        );
    }
    assert_eq!(stub.requests_to("GET /v1/tasks").len(), before);
}
