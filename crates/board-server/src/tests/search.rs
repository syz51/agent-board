use serde_json::{Value, json};

use super::{REPO, T, check};
use crate::Db;

const A: &str = "t3:search-a";

async fn setup() -> T {
    let t = T::new();
    t.register(A, Some(REPO), Some("main")).await;
    t.board("classics", &[REPO]).await;
    t
}

fn listed(v: &Value) -> Vec<String> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|task| task["id"].as_str().unwrap().to_owned())
        .collect()
}

/// Percent-encodes UTF-8 query text for HTTP request URIs in tests.
fn encode_q(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 3);
    for byte in s.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            b' ' => out.push('+'),
            b => {
                use std::fmt::Write as _;
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

async fn search(t: &T, q: &str) -> Value {
    t.ok("GET", &format!("/v1/tasks?q={}", encode_q(q)), None, None)
        .await
}

#[tokio::test]
async fn q_matches_chinese_across_scripts_and_inside_han_runs() {
    let t = setup().await;
    let simp_only = t
        .task_with(
            A,
            json!({ "board": "classics", "title": "阜阳简牍", "body": "整理记录" }),
        )
        .await;
    let trad_only = t
        .task_with(
            A,
            json!({ "board": "classics", "title": "其他条目", "body": "僅記錄阜陽" }),
        )
        .await;
    let inside_run = t
        .task_with(
            A,
            json!({
                "board": "classics",
                "title": "残片目录",
                "body": "出土於阜阳的石經殘片，附衞國與《周易》第3章校勘"
            }),
        )
        .await;
    let separated = t
        .task_with(
            A,
            json!({ "board": "classics", "title": "无关", "body": "阜，阳分列逗号两侧" }),
        )
        .await;
    let across_notes = t.task(A, "classics", "跨笔记边界").await;
    for text in ["末尾为阜", "开头为阳"] {
        t.ok(
            "POST",
            &format!("/v1/tasks/{across_notes}/notes"),
            Some(A),
            Some(json!({ "agent": A, "kind": "note", "text": text })),
        )
        .await;
    }

    // Traditional query finds Simplified-only, Traditional-only, and inside-run tasks;
    // Simplified query finds the exact same set.
    let mut want_fuyang = vec![simp_only.clone(), trad_only.clone(), inside_run.clone()];
    want_fuyang.sort();
    for q in ["阜陽", "阜阳"] {
        let mut got = listed(&search(&t, q).await);
        got.sort();
        assert_eq!(got, want_fuyang, "query={q}");
        assert!(
            !got.contains(&separated) && !got.contains(&across_notes),
            "separator should block cross-punctuation and cross-note matches for {q}"
        );
    }

    // 2-character word inside a longer Han run matches in both scripts.
    for q in [
        "石经",
        "石經",
        "残片",
        "殘片",
        "「石經」",
        "卫国",
        "衛國",
        "衞國",
    ] {
        assert_eq!(
            listed(&search(&t, q).await),
            vec![inside_run.clone()],
            "query={q}"
        );
    }

    // 1-character query matches inside a longer Han run across scripts.
    for q in ["经", "經"] {
        assert_eq!(
            listed(&search(&t, q).await),
            vec![inside_run.clone()],
            "query={q}"
        );
    }

    // Mixed Han + ASCII digits/letters inside a run.
    assert_eq!(listed(&search(&t, "第3章").await), vec![inside_run.clone()]);
    // Pure CJK punctuation finds nothing without error.
    assert_eq!(search(&t, "「」、。").await, json!([]));
}

#[tokio::test]
async fn q_ranks_chinese_title_body_notes_highlights_snippets_and_falls_back_to_any_word() {
    let t = setup().await;
    // Created in reverse of expected relevance, all at default p2.
    let in_note = t.task(A, "classics", "第三项").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{in_note}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "note", "text": "校對後補錄\n出土石經殘片" })),
    )
    .await;
    let in_body = t
        .task_with(
            A,
            json!({
                "board": "classics",
                "title": "第二项",
                "body": format!(
                    "{}出土於阜阳的石經殘片，等待进一步校勘。{}",
                    "前文背景说明很长需要截断展示。".repeat(4),
                    "后续补充材料远在片段之外。".repeat(4)
                )
            }),
        )
        .await;
    let in_title = t.task(A, "classics", "漢代石經校勘").await;
    t.task(A, "classics", "无关任务").await;

    // Simplified query against Traditional content ranks title > body > notes.
    let found = search(&t, "石经").await;
    assert_eq!(
        listed(&found),
        vec![in_title.clone(), in_body.clone(), in_note.clone()],
        "title, then body, then notes: {found}"
    );
    assert!(
        found
            .as_array()
            .unwrap()
            .iter()
            .all(|task| task.get("any_word").is_none())
    );

    // Title-only match has no snippet; body and note snippets preserve original script
    // inside `[...]` marks and trim distant context.
    assert_eq!(found[0].get("snippet"), None, "{found}");
    let body_snippet = found[1]["snippet"].as_str().unwrap();
    assert!(
        body_snippet.contains("出土於阜阳的[石經]殘片"),
        "expected original Traditional text highlighted: {body_snippet}"
    );
    assert!(body_snippet.starts_with('…'), "{body_snippet}");
    assert!(body_snippet.ends_with('…'), "{body_snippet}");
    assert_eq!(found[2]["snippet"], "校對後補錄 出土[石經]殘片");

    // Cursor pagination continues in rank order for Chinese queries.
    let first = t
        .ok(
            "GET",
            &format!("/v1/tasks?q={}&limit=2", encode_q("石经")),
            None,
            None,
        )
        .await;
    let rest = t
        .ok(
            "GET",
            &format!(
                "/v1/tasks?q={}&after={}",
                encode_q("石经"),
                listed(&first)[1]
            ),
            None,
            None,
        )
        .await;
    assert_eq!(
        [listed(&first), listed(&rest)].concat(),
        vec![in_title.clone(), in_body.clone(), in_note.clone()]
    );

    // Any-word fallback for multi-word Chinese queries when no task holds every word.
    let fallback = search(&t, "阜陽 石经 麒麟").await;
    assert_eq!(
        listed(&fallback),
        vec![in_body.clone(), in_title.clone(), in_note.clone()],
        "task with both 阜阳 and 石經 ranks first in any_word fallback: {fallback}"
    );
    assert!(
        fallback
            .as_array()
            .unwrap()
            .iter()
            .all(|task| task["any_word"] == true)
    );
    let fb_snippet = fallback[0]["snippet"].as_str().unwrap();
    assert!(fb_snippet.contains("[阜阳]"), "{fb_snippet}");
    assert!(fb_snippet.contains("[石經]"), "{fb_snippet}");

    // Mixed Latin + Chinese search and any-word fallback.
    let mixed = t
        .task_with(
            A,
            json!({
                "board": "classics",
                "title": "Mixed entry",
                "body": "catalog reference fuyang for 出土石經殘片"
            }),
        )
        .await;
    let both = search(&t, "fuyang 石经").await;
    assert_eq!(listed(&both), vec![mixed.clone()]);
    assert_eq!(both[0].get("any_word"), None);
    let any_mixed = search(&t, "fuyang 石经 zebra").await;
    assert_eq!(listed(&any_mixed)[0], mixed);
    assert!(
        any_mixed
            .as_array()
            .unwrap()
            .iter()
            .all(|task| task["any_word"] == true)
    );
}

#[tokio::test]
async fn q_chinese_follows_updates_notes_and_done_summary() {
    let t = setup().await;
    let task = t.task(A, "classics", "初始标题").await;
    assert_eq!(listed(&search(&t, "阜陽").await), Vec::<String>::new());

    let version = t.get_task(&task).await["version"].clone();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{task}"),
        Some(A),
        Some(json!({
            "agent": A,
            "version": version,
            "title": "整理阜陽漢簡",
            "body": "含石經殘片",
            "acceptance": "確認校勘無誤"
        })),
    )
    .await;
    for q in ["阜阳", "汉简", "石经", "确认"] {
        assert_eq!(listed(&search(&t, q).await), vec![task.clone()], "{q}");
    }
    assert_eq!(listed(&search(&t, "初始").await), Vec::<String>::new());

    t.ok(
        "POST",
        &format!("/v1/tasks/{task}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "finding", "text": "補記馬王堆帛書對照" })),
    )
    .await;
    assert_eq!(listed(&search(&t, "马王堆").await), vec![task.clone()]);

    assert!(t.claim(A, &task).await.0.is_success());
    let version = t.get_task(&task).await["version"].clone();
    t.ok(
        "POST",
        &format!("/v1/tasks/{task}/done"),
        Some(A),
        Some(json!({
            "agent": A,
            "version": version,
            "summary": "已完成簡牘歸檔",
            "evidence": check(0)
        })),
    )
    .await;
    assert_eq!(listed(&search(&t, "归档").await), vec![task]);
}

#[tokio::test]
async fn migration_0049_makes_preexisting_cjk_tasks_searchable_via_http() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pre-0049.db");

    // Build a database migrated only through 0048 (before CJK indexing) and populate it.
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        for (index, sql) in crate::db::MIGRATIONS[..48].iter().enumerate() {
            conn.execute_batch(sql).unwrap();
            conn.pragma_update(None, "user_version", index as i64 + 1)
                .unwrap();
        }
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('classics', 'Classics', '', 'active', '[]', 0, '[]', 0, 0); \
             INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at) VALUES \
             ('classics-1', 'classics', 1, '旧任务', '出土於阜阳的石經殘片', '', 'open', 'p2', 0, \
              't3:old', 1, 0, 10); \
             INSERT INTO notes (task, agent, kind, text, at) VALUES \
             ('classics-1', 't3:old', 'note', '歷史文獻補註', 1);",
        )
        .unwrap();
    }

    // Reopening through Db::open runs migration 0049 and reindexes existing rows.
    let db = Db::open(&path).unwrap();
    let t = T::over(db, |_| {});
    for q in ["阜陽", "阜阳", "石经", "石經", "历史文献"] {
        let found = search(&t, q).await;
        assert_eq!(listed(&found), vec!["classics-1"], "query={q}: {found}");
    }
}

#[tokio::test]
async fn q_ranks_whole_word_matches_above_prefix_matches_and_keeps_prefix_search() {
    let t = setup().await;
    // Create prefix-only tasks first so list-order tie-breakers would favor them.
    let prompt_in_title = t
        .task_with(
            A,
            json!({
                "board": "classics",
                "title": "Use the production verify schema in prompt evaluation",
                "body": "prompt review prompt check"
            }),
        )
        .await;
    let proposal_in_body = t
        .task_with(
            A,
            json!({
                "board": "classics",
                "title": "Clean up old schema",
                "body": "see proposal for providerInstanceId filtering"
            }),
        )
        .await;
    let prompt_in_notes = t.task(A, "classics", "Unrelated note holder").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{prompt_in_notes}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "note", "text": "check prompt output" })),
    )
    .await;

    // Whole-word tasks created later, covering notes, body (with prefix word in title!),
    // hyphenated/possessive forms, and plain title word.
    let pro_in_notes = t.task(A, "classics", "Another note holder").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{pro_in_notes}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "note", "text": "reproduced on the Pro" })),
    )
    .await;
    let pro_in_body_with_proposal_title = t
        .task_with(
            A,
            json!({
                "board": "classics",
                "title": "Proposal: Prune stale dirs",
                "body": "active session on laptop-pro"
            }),
        )
        .await;
    let pro_possessive_in_title = t
        .task_with(
            A,
            json!({
                "board": "classics",
                "title": "Proposal: Move Pro's repos",
                "body": "protected directory move"
            }),
        )
        .await;
    let pro_in_title = t
        .task_with(
            A,
            json!({
                "board": "classics",
                "title": "Update boards for no Claude on the Pro",
                "body": "proposes cleanup on revoke. Remove the Pro"
            }),
        )
        .await;

    let whole = listed(&search(&t, "Pro").await);
    assert_eq!(whole.len(), 7, "{whole:?}");
    // All 6 tiers in strict order:
    // 1. whole-word in title (positions 0..2)
    // 2. whole-word in body (position 2; prefix 'Proposal' in title must not promote it)
    // 3. whole-word in notes (position 3)
    // 4. prefix-only in title (position 4)
    // 5. prefix-only in body (position 5)
    // 6. prefix-only in notes (position 6)
    let title_exact: Vec<&String> = whole[..2].iter().collect();
    assert!(
        title_exact.contains(&&pro_in_title) && title_exact.contains(&&pro_possessive_in_title),
        "expected whole-word title hits first: {whole:?}"
    );
    assert_eq!(
        whole[2], pro_in_body_with_proposal_title,
        "prefix 'Proposal' in title must not promote body-only whole-word 'pro' into title tier: {whole:?}"
    );
    assert_eq!(
        whole[3], pro_in_notes,
        "whole-word hit in notes must outrank prefix-only hits in title: {whole:?}"
    );
    assert_eq!(whole[4], prompt_in_title, "{whole:?}");
    assert_eq!(whole[5], proposal_in_body, "{whole:?}");
    assert_eq!(whole[6], prompt_in_notes, "{whole:?}");

    // Cursor pagination across exact and prefix tiers produces the exact same sequence.
    let mut paged = Vec::new();
    while paged.len() < whole.len() {
        let after = paged
            .last()
            .map(|id| format!("&after={id}"))
            .unwrap_or_default();
        let page = listed(
            &t.ok(
                "GET",
                &format!("/v1/tasks?q=Pro&limit=2{after}"),
                None,
                None,
            )
            .await,
        );
        assert!(!page.is_empty(), "{paged:?}");
        paged.extend(page);
    }
    assert_eq!(paged, whole);

    // Prefix matching stays intact when no task has the whole word, and still lifts a
    // whole-word hit above a prefix hit when both exist.
    let snapshot_only = t.task(A, "classics", "Take a snapshot before deploy").await;
    assert_eq!(
        listed(&search(&t, "snap").await),
        vec![snapshot_only.clone()]
    );
    let snap_exact = t.task(A, "classics", "Run snap check").await;
    assert_eq!(
        listed(&search(&t, "snap").await),
        vec![snap_exact, snapshot_only]
    );

    // Mixed Han + trailing non-Han ranks exact suffix above prefix while keeping both.
    let han_prefix = t.task(A, "classics", "校勘石經v20").await;
    let han_exact = t.task(A, "classics", "校勘石經v2").await;
    assert_eq!(
        listed(&search(&t, "石經v2").await),
        vec![han_exact, han_prefix]
    );
}

#[tokio::test]
async fn q_multi_word_and_any_word_prefer_whole_word_matches_with_pagination() {
    let t = setup().await;
    let prefix_both = t.task(A, "classics", "Proposal: Claudette migration").await;
    let one_exact = t
        .task(A, "classics", "Proposal: keep Claude off host")
        .await;
    let both_exact = t.task(A, "classics", "Keep Claude off the Pro").await;

    // Multi-word AND: all-whole-word > some-whole-word > prefix-only.
    let whole = listed(&search(&t, "Pro Claude").await);
    assert_eq!(
        whole,
        vec![both_exact.clone(), one_exact.clone(), prefix_both.clone()]
    );
    // Paginate 1 item at a time across all three exact/some/prefix tiers.
    let mut paged = Vec::new();
    while paged.len() < whole.len() {
        let after = paged
            .last()
            .map(|id| format!("&after={id}"))
            .unwrap_or_default();
        let page = listed(
            &t.ok(
                "GET",
                &format!("/v1/tasks?q=Pro+Claude&limit=1{after}"),
                None,
                None,
            )
            .await,
        );
        assert_eq!(page.len(), 1, "{paged:?}");
        paged.extend(page);
    }
    assert_eq!(paged, whole);

    // Multi-word where one term matches only as prefix ("snap" -> "snapshot"):
    // whole-word "Pro" + "snapshot" still outranks prefix "Proposal" + "snapshot".
    let prop_snap = t.task(A, "classics", "Proposal: snapshot runner").await;
    let pro_snap = t.task(A, "classics", "Pro snapshot runner").await;
    assert_eq!(
        listed(&search(&t, "Pro snap").await),
        vec![pro_snap.clone(), prop_snap.clone()]
    );

    // Automatic any-word fallback and explicit `any_word=true` both rank whole-word
    // hits above prefix-only hits and paginate cleanly.
    let fallback = search(&t, "Pro nonexistent").await;
    let fallback_ids = listed(&fallback);
    assert!(
        fallback
            .as_array()
            .unwrap()
            .iter()
            .all(|task| task["any_word"] == true)
    );
    let exact_set = [&both_exact, &pro_snap];
    let prefix_set = [&prefix_both, &one_exact, &prop_snap];
    let max_exact_pos = exact_set
        .iter()
        .map(|id| fallback_ids.iter().position(|x| x == *id).unwrap())
        .max()
        .unwrap();
    let min_prefix_pos = prefix_set
        .iter()
        .map(|id| fallback_ids.iter().position(|x| x == *id).unwrap())
        .min()
        .unwrap();
    assert!(
        max_exact_pos < min_prefix_pos,
        "whole-word hits must precede prefix-only hits in any_word fallback: {fallback_ids:?}"
    );

    // Paginate through explicit `any_word=true` with `limit=2`.
    let explicit = listed(
        &t.ok(
            "GET",
            "/v1/tasks?q=Pro+nonexistent&any_word=true",
            None,
            None,
        )
        .await,
    );
    assert_eq!(explicit, fallback_ids);
    let mut any_paged = Vec::new();
    while any_paged.len() < explicit.len() {
        let after = any_paged
            .last()
            .map(|id| format!("&after={id}"))
            .unwrap_or_default();
        let page = listed(
            &t.ok(
                "GET",
                &format!("/v1/tasks?q=Pro+nonexistent&any_word=true&limit=2{after}"),
                None,
                None,
            )
            .await,
        );
        assert!(!page.is_empty(), "{any_paged:?}");
        any_paged.extend(page);
    }
    assert_eq!(any_paged, explicit);
}

#[tokio::test]
async fn q_whole_word_ranking_composes_with_live_feedback_filter() {
    let t = setup().await;
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({"slug": "board-feedback", "title": "Board Feedback"})),
    )
    .await;
    let prefix_fb = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({
                "agent": A,
                "about": "board",
                "activity": "explore",
                "text": "prompt evaluation fails"
            })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let exact_fb = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({
                "agent": A,
                "about": "board",
                "activity": "explore",
                "text": "issue on the Pro"
            })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // `live=true` injects a nested `WITH RECURSIVE` subquery; verify it composes cleanly
    // with the outer `WITH exact_every AS MATERIALIZED` CTE.
    let found = t
        .ok(
            "GET",
            "/v1/tasks?board=board-feedback&live=true&q=Pro",
            None,
            None,
        )
        .await;
    assert_eq!(listed(&found), vec![exact_fb, prefix_fb]);
}
