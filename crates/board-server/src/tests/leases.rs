use chrono::TimeDelta;
use serde_json::{Value, json};

use super::{REPO, T, check, iso, lease_ttl, stale_after, start, touch_window};
use crate::ops::leases::sweep_expired;

const A: &str = "t3:alpha";
const B: &str = "t3:beta";

async fn lease(t: &T, agent: &str, globs: &[&str]) -> Value {
    t.ok(
        "POST",
        "/v1/leases",
        Some(agent),
        Some(json!({
            "agent": agent, "repo": REPO, "globs": globs,
        })),
    )
    .await
}

async fn lease_for(t: &T, agent: &str, task: &str, globs: &[&str]) -> Value {
    t.ok(
        "POST",
        "/v1/leases",
        Some(agent),
        Some(json!({
            "agent": agent, "repo": REPO, "globs": globs, "task": task,
        })),
    )
    .await
}

/// The `lease_released` events that name `task`.
async fn released(t: &T, task: &str) -> Vec<Value> {
    let page = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    page["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "lease_released" && e["task"] == task)
        .cloned()
        .collect()
}

/// The holders of the `conflicts` in a lease answer, sorted.
fn holders(answer: &Value) -> Vec<String> {
    let mut out: Vec<String> = answer["conflicts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["agent"].as_str().unwrap().to_owned())
        .collect();
    out.sort();
    out
}

fn sweep(t: &T) -> usize {
    t.state
        .db()
        .write(|| t.state.now(), t.state.settings(), sweep_expired)
        .unwrap()
}

#[tokio::test]
async fn overlapping_leases_report_live_peers() {
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    let first = lease(&t, A, &["crates/board-server/**"]).await;
    assert_eq!(first["conflicts"], json!([]));
    assert_eq!(first["leases"][0]["expires_at"], iso(start() + lease_ttl()));

    let second = lease(&t, B, &["crates/board-server/src/*.rs", "web/**"]).await;
    assert_eq!(second["leases"].as_array().unwrap().len(), 2);
    let conflicts = second["conflicts"].as_array().unwrap();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0]["agent"], A);
    // Leases are advisory: B holds its leases anyway.
    assert_eq!(
        t.count("SELECT COUNT(*) FROM leases WHERE agent = 't3:beta'"),
        2
    );

    let disjoint = lease(&t, B, &["docs/**"]).await;
    assert_eq!(disjoint["conflicts"], json!([]));

    // A stale holder does not conflict.
    t.advance(stale_after() + TimeDelta::hours(1));
    t.register(B, Some(REPO), None).await;
    t.exec(&format!(
        "UPDATE leases SET expires_at = expires_at + {}",
        (stale_after() * 2).num_milliseconds()
    ));
    let later = lease(&t, B, &["crates/board-server/src/lib.rs"]).await;
    assert_eq!(later["conflicts"], json!([]));
}

#[tokio::test]
async fn leases_renew_expire_and_release() {
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    let id = lease(&t, A, &["src/**"]).await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    let half = TimeDelta::seconds(lease_ttl().num_seconds() / 2);
    t.advance(half);
    // Re-leasing the same glob renews the same lease.
    let renewed = lease(&t, A, &["src/**"]).await;
    assert_eq!(renewed["leases"][0]["id"], id);
    assert_eq!(
        renewed["leases"][0]["expires_at"],
        iso(start() + half + lease_ttl())
    );
    // A touch in the repo renews it too.
    t.advance(half);
    t.ok(
        "POST",
        "/v1/touches",
        Some(A),
        Some(json!({
            "agent": A, "repo": REPO, "paths": ["src/lib.rs"],
        })),
    )
    .await;
    assert_eq!(sweep(&t), 0);
    t.advance(lease_ttl() - TimeDelta::minutes(1));
    assert_eq!(sweep(&t), 0);
    assert_eq!(
        lease(&t, B, &["src/main.rs"]).await["conflicts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    t.advance(TimeDelta::minutes(1));
    assert_eq!(sweep(&t), 1);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM leases WHERE agent = 't3:alpha'"),
        0
    );
    let expired = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let expired: Vec<_> = expired["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "lease_expired")
        .collect();
    assert_eq!(expired.len(), 1);
    assert_eq!(
        (
            expired[0]["actor"].as_str(),
            expired[0]["payload"]["agent"].as_str()
        ),
        (Some("server"), Some(A))
    );

    let mine = lease(&t, A, &["docs/*.md"]).await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    let path = format!("/v1/leases/{mine}");
    let (s, _) = t.call("DELETE", &path, Some(B), None).await;
    assert_eq!(s.as_u16(), 403);
    let (s, _) = t.call("DELETE", &path, Some(A), None).await;
    assert_eq!(s.as_u16(), 204);
    let (s, _) = t.call("DELETE", &path, Some(A), None).await;
    assert_eq!(s.as_u16(), 204);

    let (s, _) = t
        .call(
            "POST",
            "/v1/leases",
            Some(A),
            Some(json!({
                "agent": A, "repo": REPO, "globs": ["src/**"], "ttl_secs": 600,
            })),
        )
        .await;
    assert!(s.is_success());
    for bad in [
        json!([]),
        json!(["../etc/**"]),
        json!(["/abs/**"]),
        json!(["src/[x"]),
    ] {
        let (status, code, _) = t
            .fail(
                "POST",
                "/v1/leases",
                Some(A),
                Some(json!({
                    "agent": A, "repo": REPO, "globs": bad,
                })),
            )
            .await;
        assert_eq!((status, code.as_str()), (400, "invalid"), "{bad}");
    }
}

#[tokio::test]
async fn touches_report_peer_leases_and_recent_touches() {
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    let touch = |agent: &'static str, paths: &'static [&'static str]| {
        let t = &t;
        async move {
            t.ok(
                "POST",
                "/v1/touches",
                Some(agent),
                Some(json!({
                    "agent": agent, "repo": REPO, "paths": paths,
                })),
            )
            .await
        }
    };
    assert_eq!(touch(A, &["src/parse.rs"]).await["overlaps"], json!([]));
    lease(&t, A, &["src/*.rs"]).await;
    t.advance(TimeDelta::minutes(5));
    let overlaps = touch(B, &["src/parse.rs", "README.md"]).await["overlaps"].clone();
    let overlaps = overlaps.as_array().unwrap();
    assert_eq!(overlaps.len(), 2, "{overlaps:?}");
    assert_eq!(
        (overlaps[0]["via"].as_str(), overlaps[0]["path"].as_str()),
        (Some("lease"), Some("src/parse.rs"))
    );
    assert_eq!(overlaps[1]["via"], "touch");
    assert_eq!(overlaps[1]["at"], "2026-11-06T12:00:00Z");
    assert!(overlaps[0]["handle"].as_str().unwrap().starts_with("t3:"));

    // Once the touch is older than the window and A's lease has expired, nothing overlaps.
    t.advance(touch_window().max(lease_ttl()) + TimeDelta::minutes(1));
    let overlaps = touch(B, &["src/parse.rs"]).await["overlaps"].clone();
    assert_eq!(
        overlaps,
        json!([]),
        "A's lease expired and its touch is old"
    );
    let (status, _, _) = t
        .fail(
            "POST",
            "/v1/touches",
            Some(A),
            Some(json!({
                "agent": A, "repo": REPO, "paths": ["../outside"],
            })),
        )
        .await;
    assert_eq!(status, 400);
}

#[tokio::test]
async fn repeated_globs_are_leased_once() {
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    let result = lease(&t, A, &["src/**", "docs/**", "src/**"]).await;
    let globs: Vec<&str> = result["leases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["glob"].as_str().unwrap())
        .collect();
    assert_eq!(globs, ["src/**", "docs/**"]);
    assert_eq!(t.count("SELECT count(*) FROM leases"), 2);
}

#[tokio::test]
async fn a_peers_edit_found_by_a_shell_scan_is_not_the_scanners() {
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    let send = |agent: &'static str, path: &'static str, scanned: bool, modified: &str| {
        let t = &t;
        let body = json!({
            "agent": agent, "repo": REPO, "paths": [path], "scanned": scanned,
            "modified": { path: modified },
        });
        async move { t.ok("POST", "/v1/touches", Some(agent), Some(body)).await }
    };
    let paths = |t: &T, agent: &str| {
        t.count(&format!(
            "SELECT COUNT(*) FROM touches WHERE agent = '{agent}'"
        ))
    };
    let edited = "2026-11-06T12:00:00.250Z";

    // B's shell scan reports first, then A's Edit of the same write: A is not warned
    // about B, and B's scanned touch is gone.
    send(B, "hooks/shell.js", true, edited).await;
    let result = send(A, "hooks/shell.js", false, edited).await;
    assert_eq!(result["overlaps"], json!([]), "{result}");
    assert_eq!(paths(&t, B), 0);

    // A's Edit reports first, then B's scan finds the same write: not recorded for B, and
    // B learns A touched it.
    send(A, "hooks/run.js", false, edited).await;
    let since = t.count("SELECT MAX(seq) FROM events");
    let result = send(B, "hooks/run.js", true, edited).await;
    assert_eq!(result["overlaps"][0]["agent"], A, "{result}");
    assert_eq!(paths(&t, B), 0);
    assert_eq!(
        t.count("SELECT MAX(seq) FROM events"),
        since,
        "no files_touched"
    );

    // A file B's command wrote itself has its own time: recorded for B, and A's later edit
    // is a real overlap.
    send(B, "hooks/build.js", true, "2026-11-06T12:00:01Z").await;
    assert_eq!(paths(&t, B), 1);
    let result = send(A, "hooks/build.js", false, "2026-11-06T12:00:05Z").await;
    assert_eq!(result["overlaps"][0]["agent"], B, "{result}");

    // A's alerts: B's real write of build.js, not B's scan of A's shell.js edit, whose
    // files_touched event came before A's touch removed it.
    let alerts = t.ok("GET", "/v1/snapshot?kind=alerts", Some(A), None).await;
    let alerts = alerts["text"].as_str().unwrap();
    assert!(alerts.contains("edited hooks/build.js"), "{alerts}");
    assert!(!alerts.contains("hooks/shell.js"), "{alerts}");

    // A scan never replaces the scanner's own earlier edit-tool touch, so a peer's matching
    // write cannot remove it.
    send(B, "src/own.rs", false, "2026-11-06T11:00:00Z").await;
    send(B, "src/own.rs", true, edited).await;
    send(A, "src/own.rs", false, edited).await;
    assert_eq!(
        t.count("SELECT COUNT(*) FROM touches WHERE agent = 't3:beta' AND path = 'src/own.rs'"),
        1
    );

    // A peer on another device cannot share the work tree: its equal time proves nothing.
    const C: &str = "t3:gamma";
    t.register(C, Some(REPO), None).await;
    send(C, "src/far.rs", true, edited).await;
    t.exec("UPDATE agents SET device = 'pc' WHERE id = 't3:gamma'");
    let result = send(A, "src/far.rs", false, edited).await;
    assert_eq!(result["overlaps"][0]["agent"], C, "{result}");

    // Times only for paths in the request.
    let (status, _, _) = t
        .fail(
            "POST",
            "/v1/touches",
            Some(A),
            Some(json!({
                "agent": A, "repo": REPO, "paths": ["a.rs"], "modified": { "b.rs": edited },
            })),
        )
        .await;
    assert_eq!(status, 400);
}

async fn touch(t: &T, agent: &str, paths: &[&str]) -> Value {
    t.ok(
        "POST",
        "/v1/touches",
        Some(agent),
        Some(json!({"agent": agent, "repo": REPO, "paths": paths})),
    )
    .await
}

fn agents_in(overlaps: &Value) -> Vec<String> {
    let mut agents: Vec<String> = overlaps
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["agent"].as_str().unwrap().to_owned())
        .collect();
    agents.sort();
    agents.dedup();
    agents
}

async fn alerts(t: &T, agent: &str) -> String {
    let snap = t
        .ok(
            "GET",
            &format!(
                "/v1/snapshot?agent={}&kind=alerts",
                agent.replace('%', "%25")
            ),
            Some(agent),
            None,
        )
        .await;
    snap["text"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn a_delegated_child_and_its_parent_never_overlap_each_other() {
    const PARENT: &str = "t3:b8745db9-8b9a-4047-8e1d-15b7ac1b2f40";
    const CHILD: &str = "t3:thread:delegated-task:command%3Amcp%3Ac1%3Adelegate-task%3At1";
    const SIBLING: &str = "t3:thread:delegated-task:command%3Amcp%3Ac2%3Adelegate-task%3At2";
    const GRANDCHILD: &str = "t3:thread:delegated-task:command%3Amcp%3Ac3%3Adelegate-task%3At3";
    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.register(PARENT, Some(REPO), Some("main")).await;
    for (child, parent) in [(CHILD, PARENT), (SIBLING, PARENT), (GRANDCHILD, CHILD)] {
        t.ok(
            "POST",
            "/v1/agents",
            Some(child),
            Some(json!({
                "id": child, "runtime": "claude", "device": "mac", "repo": REPO,
                "branch": "main",
                "native_ids": {"t3_thread": &child[3..], "t3_parent": &parent[3..]},
            })),
        )
        .await;
    }
    // A re-registration without it keeps the parent: native ids are merged.
    t.register(CHILD, Some(REPO), Some("main")).await;
    alerts(&t, PARENT).await;
    alerts(&t, CHILD).await;

    // The parent prepared the files and leased them before delegating.
    touch(&t, PARENT, &["src/lib.rs"]).await;
    lease(&t, PARENT, &["src/**"]).await;

    // Its child edits and leases them without a warning either way.
    assert_eq!(
        touch(&t, CHILD, &["src/lib.rs"]).await["overlaps"],
        json!([])
    );
    assert_eq!(
        lease(&t, CHILD, &["src/*.rs"]).await["conflicts"],
        json!([])
    );
    let child_alerts = alerts(&t, CHILD).await;
    assert!(!child_alerts.contains("! "), "{child_alerts}");
    let parent_alerts = alerts(&t, PARENT).await;
    assert!(!parent_alerts.contains("! "), "{parent_alerts}");

    // The child's own child is family to both, all the way up.
    alerts(&t, GRANDCHILD).await;
    assert_eq!(
        touch(&t, GRANDCHILD, &["src/lib.rs"]).await["overlaps"],
        json!([])
    );
    assert_eq!(
        lease(&t, GRANDCHILD, &["src/lib.rs"]).await["conflicts"],
        json!([])
    );
    for agent in [PARENT, CHILD, GRANDCHILD] {
        let text = alerts(&t, agent).await;
        assert!(!text.contains("! "), "{agent}: {text}");
    }

    // Two children of one parent are peers: their overlaps are real, down their lines.
    let overlaps = touch(&t, SIBLING, &["src/lib.rs"]).await["overlaps"].clone();
    assert_eq!(agents_in(&overlaps), [CHILD, GRANDCHILD], "{overlaps}");
    let child_alerts = alerts(&t, CHILD).await;
    assert!(child_alerts.contains("edited src/lib.rs"), "{child_alerts}");
    // And any other thread is a peer of the parent.
    let parent_alerts = alerts(&t, PARENT).await;
    assert!(!parent_alerts.contains("! "), "{parent_alerts}");
    t.register(B, Some(REPO), Some("main")).await;
    let overlaps = touch(&t, B, &["src/lib.rs"]).await["overlaps"].clone();
    assert_eq!(
        agents_in(&overlaps),
        [PARENT, CHILD, SIBLING, GRANDCHILD],
        "{overlaps}"
    );
    let parent_alerts = alerts(&t, PARENT).await;
    assert!(
        parent_alerts.contains("edited src/lib.rs"),
        "{parent_alerts}"
    );
}

#[tokio::test]
async fn one_write_found_by_two_peers_shell_scans_is_neither_ones_overlap() {
    let t = T::new();
    const C: &str = "t3:gamma";
    for agent in [A, B, C] {
        t.register(agent, Some(REPO), None).await;
    }
    let scan = |agent: &'static str, path: &'static str, modified: &'static str| {
        let t = &t;
        let body = json!({
            "agent": agent, "repo": REPO, "paths": [path], "scanned": true,
            "modified": { path: modified },
        });
        async move { t.ok("POST", "/v1/touches", Some(agent), Some(body)).await }
    };
    let written = "2026-11-06T12:00:00.250Z";
    // C leases the area, so it hears about every edit there.
    lease(&t, C, &["src/**"]).await;
    for agent in [A, B, C] {
        alerts(&t, agent).await;
    }

    // A's script writes src/a.rs during B's read-only shell call: both scans find the same
    // write. Whichever report comes first, neither is warned about the other.
    let first = scan(A, "src/a.rs", written).await;
    let second = scan(B, "src/a.rs", written).await;
    assert_eq!(agents_in(&first["overlaps"]), vec![C], "{first}");
    assert_eq!(agents_in(&second["overlaps"]), vec![C], "{second}");
    // A third peer still hears of the write, from both scans.
    let text = alerts(&t, C).await;
    assert_eq!(text.matches(" edited src/a.rs").count(), 2, "{text}");
    let first = scan(B, "src/b.rs", written).await;
    let second = scan(A, "src/b.rs", written).await;
    assert_eq!(agents_in(&first["overlaps"]), vec![C], "{first}");
    assert_eq!(agents_in(&second["overlaps"]), vec![C], "{second}");
    for agent in [A, B] {
        let text = alerts(&t, agent).await;
        assert!(!text.contains("edited"), "{agent}: {text}");
    }

    // A shell write of A's alone, with no peer scan finding it, is still A's: B's later
    // write of the file overlaps it, and B's alerts say so.
    scan(A, "src/c.rs", written).await;
    let later = scan(B, "src/c.rs", "2026-11-06T12:00:09Z").await;
    assert_eq!(agents_in(&later["overlaps"]), vec![A, C], "{later}");
    let text = alerts(&t, B).await;
    assert!(
        text.contains(" edited src/c.rs <1m ago; you edited it"),
        "{text}"
    );
    let text = alerts(&t, A).await;
    assert!(
        text.contains(" edited src/c.rs <1m ago; you edited it"),
        "{text}"
    );

    // A peer on another device cannot share the work tree: an equal time is a real overlap.
    let pc = t
        .as_user("POST", "/v1/admin/devices", Some(json!({ "name": "pc" })))
        .await
        .1;
    let pc_bearer = format!("Bearer {}", pc["token"].as_str().unwrap());
    t.exec("UPDATE agents SET device = 'pc' WHERE id = 't3:beta'");
    scan(A, "src/d.rs", written).await;
    let (s, far) = t
        .send(
            "POST",
            "/v1/touches",
            &[("authorization", pc_bearer.as_str()), ("x-board-agent", B)],
            Some(json!({
                "agent": B, "repo": REPO, "paths": ["src/d.rs"], "scanned": true,
                "modified": { "src/d.rs": written },
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{far}");
    assert_eq!(agents_in(&far["overlaps"]), vec![A, C], "{far}");
}

#[tokio::test]
async fn a_task_lease_outside_its_boards_repos_warns_and_stays_put() {
    const OTHER: &str = "github.com/acme/dotfiles";
    const SECOND: &str = "github.com/acme/site";
    let t = T::new();
    t.register(A, Some(OTHER), None).await;
    t.board("factory", &[REPO]).await;
    t.board("pair", &[REPO, SECOND]).await;
    t.board("loose", &[]).await;
    let one = t.task(A, "factory", "One repo").await;
    let two = t.task(A, "pair", "Two repos").await;
    let free = t.task(A, "loose", "No repos").await;
    let lease = |repo: &str, task: Option<&str>| json!({ "agent": A, "repo": repo, "globs": ["src/app/main.rs"], "task": task });

    // From a checkout of a repo the task's board does not list, the lease is still the
    // caller's, in the repo it named, and the answer warns, naming the board's repos.
    for (task, listed) in [(&one, vec![REPO]), (&two, vec![REPO, SECOND])] {
        let v = t
            .ok(
                "POST",
                "/v1/leases",
                Some(A),
                Some(lease(OTHER, Some(task))),
            )
            .await;
        assert_eq!(v["leases"][0]["repo"], OTHER, "{v}");
        let warning = v["warning"].as_str().unwrap();
        assert!(
            warning.contains(task.as_str()) && warning.contains(OTHER),
            "{v}"
        );
        for repo in listed {
            assert!(warning.contains(repo), "{v}");
        }
    }
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM leases WHERE repo = '{OTHER}'"
        )),
        1
    );

    // A listed repo, a board without repos, and no task: no warning.
    for body in [
        lease(SECOND, Some(&two)),
        lease(OTHER, Some(&free)),
        lease(OTHER, None),
    ] {
        // Each starts from no lease, so re-leasing src/** for another task does not warn.
        t.exec("DELETE FROM leases");
        let v = t.ok("POST", "/v1/leases", Some(A), Some(body)).await;
        assert!(v.get("warning").is_none(), "{v}");
    }
}

#[tokio::test]
async fn leases_end_with_their_task() {
    const C: &str = "t3:gamma";
    const D: &str = "t3:delta";
    const E: &str = "t3:epsilon";
    let t = T::new();
    t.board("app", &[REPO]).await;
    t.set_parallel_tasks("app", 4).await;
    for agent in [A, B, C, D, E] {
        t.register(agent, Some(REPO), None).await;
    }
    let finished = t.task(A, "app", "Finished").await;
    let dropped = t.task(C, "app", "Dropped").await;
    let working = t.task(D, "app", "Working").await;
    let parked = t.task(E, "app", "Parked").await;
    for (agent, task) in [(A, &finished), (C, &dropped), (D, &working), (E, &parked)] {
        assert!(t.claim(agent, task).await.0.is_success());
    }
    lease_for(&t, A, &finished, &["src/done.rs"]).await;
    // A lease naming the task by another agent, such as its child, ends with it too.
    lease_for(&t, B, &finished, &["src/child.rs"]).await;
    lease(&t, A, &["src/untasked.rs"]).await;
    lease_for(&t, C, &dropped, &["src/dropped.rs"]).await;
    lease_for(&t, D, &working, &["src/working.rs"]).await;
    lease_for(&t, E, &parked, &["src/parked.rs"]).await;

    // Done by its owner: both leases naming it are released, each with an event.
    assert!(t.done(A, &finished, check(0)).await.0.is_success());
    let events = released(&t, &finished).await;
    let mut seen: Vec<(&str, &str, &str)> = events
        .iter()
        .map(|e| {
            (
                e["actor"].as_str().unwrap(),
                e["payload"]["agent"].as_str().unwrap(),
                e["payload"]["glob"].as_str().unwrap(),
            )
        })
        .collect();
    seen.sort();
    assert_eq!(seen, [(A, A, "src/done.rs"), (A, B, "src/child.rs")]);
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM leases WHERE task = '{finished}'"
        )),
        0
    );

    // Dropped by the user (acting as B), not its owner: its lease ends too.
    let version = t.get_task(&dropped).await["version"].clone();
    let bearer = format!("Bearer {}", t.user_token);
    let (s, v) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{dropped}"),
            &[("authorization", bearer.as_str()), ("x-board-agent", B)],
            Some(json!({ "agent": B, "version": version, "status": "dropped" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let events = released(&t, &dropped).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["actor"], B);
    assert_eq!(events[0]["payload"]["agent"], C);
    assert_eq!(events[0]["payload"]["repo"], REPO);

    // Moved to review and back, or to blocked: its owner's work may resume, so its leases stay.
    assert!(
        t.patch(D, &working, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    assert!(
        t.patch(D, &working, json!({ "status": "doing" }))
            .await
            .0
            .is_success()
    );
    assert!(
        t.patch(
            E,
            &parked,
            json!({ "status": "blocked", "blocked_reason": "waiting" })
        )
        .await
        .0
        .is_success()
    );
    assert!(released(&t, &working).await.is_empty());
    assert!(released(&t, &parked).await.is_empty());

    // Another agent leasing every path is warned only by leases of work still going: the
    // doing task's, the blocked task's and the lease that names no task.
    let answer = lease(
        &t,
        B,
        &[
            "src/done.rs",
            "src/dropped.rs",
            "src/working.rs",
            "src/parked.rs",
            "src/untasked.rs",
        ],
    )
    .await;
    assert_eq!(holders(&answer), [A, D, E]);
    let globs: Vec<&str> = answer["conflicts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["glob"].as_str().unwrap())
        .collect();
    assert_eq!(
        globs,
        ["src/untasked.rs", "src/working.rs", "src/parked.rs"]
    );

    // A touch of the closed tasks' paths reports only B's new leases, none of the ended ones.
    let touched = t
        .ok(
            "POST",
            "/v1/touches",
            Some(C),
            Some(json!({
                "agent": C, "repo": REPO, "paths": ["src/done.rs", "src/dropped.rs"],
            })),
        )
        .await;
    let leased: Vec<&str> = touched["overlaps"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|o| o["via"] == "lease")
        .map(|o| o["agent"].as_str().unwrap())
        .collect();
    assert_eq!(leased, [B, B]);
}

#[tokio::test]
async fn resolving_a_feedback_item_ends_its_leases() {
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    let item = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({ "about": "board", "text": "leases outlive tasks" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(t.claim(A, &item).await.0.is_success());
    lease_for(&t, A, &item, &["src/fix.rs"]).await;
    let (s, _) = t
        .call(
            "POST",
            &format!("/v1/feedback/{item}/resolve"),
            Some(A),
            Some(json!({ "kind": "declined", "reason": "works as designed" })),
        )
        .await;
    assert!(s.is_success());
    assert_eq!(released(&t, &item).await.len(), 1);
    assert!(holders(&lease(&t, B, &["src/fix.rs"]).await).is_empty());
}

#[tokio::test]
async fn leases_end_on_release_review_done_and_unowned_drop_but_not_for_another_task() {
    const C: &str = "t3:gamma";
    const D: &str = "t3:delta";
    let t = T::new();
    t.board("app", &[REPO]).await;
    t.set_parallel_tasks("app", 4).await;
    for agent in [A, B, C, D] {
        t.register(agent, Some(REPO), None).await;
    }
    let lease_ids = |answer: &Value| -> Vec<Value> {
        answer["leases"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l["task"].clone())
            .collect()
    };

    // Done from review.
    let reviewed = t.task(A, "app", "Reviewed").await;
    assert!(t.claim(A, &reviewed).await.0.is_success());
    lease_for(&t, A, &reviewed, &["src/reviewed.rs"]).await;
    assert!(
        t.patch(A, &reviewed, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    assert!(released(&t, &reviewed).await.is_empty());
    assert!(t.done(A, &reviewed, check(0)).await.0.is_success());
    let events = released(&t, &reviewed).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["board"], "app");

    // Released to open: the next owner is not warned about its own task's files.
    let handed = t.task(B, "app", "Handed back").await;
    assert!(t.claim(B, &handed).await.0.is_success());
    lease_for(&t, B, &handed, &["src/handed.rs"]).await;
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{handed}/release"),
            Some(B),
            Some(json!({ "agent": B })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(released(&t, &handed).await.len(), 1);
    assert!(t.claim(C, &handed).await.0.is_success());
    assert!(holders(&lease_for(&t, C, &handed, &["src/handed.rs"]).await).is_empty());

    // An unowned open task leased by one agent and dropped by another.
    let idea = t.task(D, "app", "Idea").await;
    lease_for(&t, D, &idea, &["src/idea.rs"]).await;
    assert!(
        t.patch(A, &idea, json!({ "status": "dropped" }))
            .await
            .0
            .is_success()
    );
    let events = released(&t, &idea).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(
        (
            events[0]["actor"].as_str(),
            events[0]["payload"]["agent"].as_str()
        ),
        (Some(A), Some(D))
    );

    // A lease for a task already closed names no task, and says so.
    let late = lease_for(&t, D, &idea, &["src/late.rs"]).await;
    assert_eq!(lease_ids(&late), [Value::Null]);
    assert!(
        late["warning"].as_str().unwrap().contains("is dropped"),
        "{late}"
    );

    // One glob leased for two pieces of work names neither, so closing one keeps it.
    let first = t.task(A, "app", "First").await;
    assert!(t.claim(A, &first).await.0.is_success());
    let plain = lease(&t, A, &["src/shared.rs"]).await;
    assert_eq!(lease_ids(&plain), [Value::Null]);
    let again = lease_for(&t, A, &first, &["src/shared.rs", "src/first.rs"]).await;
    assert_eq!(lease_ids(&again), [Value::Null, json!(first)]);
    assert!(
        again["warning"].as_str().unwrap().contains("src/shared.rs"),
        "{again}"
    );
    // Leasing it for the same task again is a plain renewal, without a warning.
    let renewed = lease_for(&t, A, &first, &["src/first.rs"]).await;
    assert_eq!(lease_ids(&renewed), [json!(first)]);
    assert!(renewed.get("warning").is_none(), "{renewed}");
    assert!(t.done(A, &first, check(0)).await.0.is_success());
    let globs: Vec<String> = released(&t, &first)
        .await
        .iter()
        .map(|e| e["payload"]["glob"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(globs, ["src/first.rs"]);
    assert_eq!(holders(&lease(&t, B, &["src/shared.rs"]).await), [A]);
}

#[tokio::test]
async fn a_feedback_item_resolved_by_the_user_ends_its_leases() {
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    let item = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({ "about": "board", "text": "leases outlive tasks" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(t.claim(A, &item).await.0.is_success());
    lease_for(&t, A, &item, &["src/fix.rs"]).await;
    let (s, v) = t
        .as_user(
            "POST",
            &format!("/v1/feedback/{item}/resolve"),
            Some(json!({ "kind": "declined", "reason": "works as designed" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let events = released(&t, &item).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(
        (
            events[0]["actor"].as_str(),
            events[0]["payload"]["agent"].as_str()
        ),
        (Some("user"), Some(A))
    );
}

#[tokio::test]
async fn lease_created_at_and_touch_overlaps_identify_the_earlier_lease() {
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    t.board("acme", &[REPO]).await;
    t.set_parallel_tasks("acme", 2).await;
    let first_task = t.task(A, "acme", "Earlier lease holder").await;
    let second_task = t.task(B, "acme", "Later lease taker").await;
    assert!(t.claim(A, &first_task).await.0.is_success());
    assert!(t.claim(B, &second_task).await.0.is_success());

    // A leases first (clean, no conflicts).
    let a_first = lease_for(&t, A, &first_task, &["docs/notes/a.md"]).await;
    assert_eq!(a_first["conflicts"], json!([]));
    assert_eq!(a_first["leases"][0]["created_at"], iso(start()));

    // Two minutes later B takes an overlapping broad glob lease.
    t.advance(TimeDelta::minutes(2));
    let b_second = lease_for(&t, B, &second_task, &["docs/notes/**"]).await;
    assert_eq!(
        b_second["leases"][0]["created_at"],
        iso(start() + TimeDelta::minutes(2))
    );
    assert_eq!(b_second["conflicts"].as_array().unwrap().len(), 1);
    assert_eq!(b_second["conflicts"][0]["agent"], A);
    assert_eq!(b_second["conflicts"][0]["task"], first_task);
    assert_eq!(b_second["conflicts"][0]["created_at"], iso(start()));

    // Renewing A's live lease keeps its original created_at so A stays the earlier holder.
    t.advance(TimeDelta::minutes(5));
    let a_renewed = lease_for(&t, A, &first_task, &["docs/notes/a.md"]).await;
    assert_eq!(a_renewed["leases"][0]["created_at"], iso(start()));
    assert_eq!(
        a_renewed["conflicts"][0]["created_at"],
        iso(start() + TimeDelta::minutes(2))
    );
    let b_lease_id = b_second["leases"][0]["id"].as_i64().unwrap();
    assert_eq!(a_renewed["later_conflicts"], json!([b_lease_id]));
    assert!(b_second.get("later_conflicts").is_none());

    // Leasing a disjoint path under B's earlier broad glob must NOT put B in later_conflicts
    // merely because A holds an earlier lease on a different path (`docs/notes/a.md`).
    let a_disjoint = lease_for(&t, A, &first_task, &["docs/notes/b.md"]).await;
    assert_eq!(a_disjoint["conflicts"].as_array().unwrap().len(), 1);
    assert!(a_disjoint.get("later_conflicts").is_none());
    let a_mixed = lease_for(&t, A, &first_task, &["docs/notes/a.md", "docs/notes/b.md"]).await;
    assert!(a_mixed.get("later_conflicts").is_none());

    // Taking a new sub-glob while already holding an earlier live lease still reports B in
    // later_conflicts (covering narrowed globs as well as direct renewals).
    let a_broad = lease_for(&t, A, &first_task, &["docs/guides/**"]).await;
    assert!(a_broad.get("later_conflicts").is_none());
    t.advance(TimeDelta::minutes(1));
    let b_text = lease_for(&t, B, &second_task, &["docs/guides/intro.md"]).await;
    let b_text_id = b_text["leases"][0]["id"].as_i64().unwrap();
    assert!(b_text.get("later_conflicts").is_none());
    t.advance(TimeDelta::minutes(1));
    let a_narrow = lease_for(&t, A, &first_task, &["docs/guides/intro.md"]).await;
    assert_eq!(a_narrow["later_conflicts"], json!([b_text_id]));

    // When A edits the file, POST /v1/touches reports B's lease with your_lease_earlier = true.
    let a_touch = t
        .ok(
            "POST",
            "/v1/touches",
            Some(A),
            Some(json!({ "agent": A, "repo": REPO, "paths": ["docs/notes/a.md"] })),
        )
        .await;
    let a_lease_overlap = a_touch["overlaps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["via"] == "lease")
        .expect("A sees B's overlapping lease");
    assert_eq!(a_lease_overlap["agent"], B);
    assert_eq!(a_lease_overlap["task"], second_task);
    assert_eq!(a_lease_overlap["your_lease_earlier"], true);

    // When B edits the file, POST /v1/touches reports A's lease with your_lease_earlier = false.
    let b_touch = t
        .ok(
            "POST",
            "/v1/touches",
            Some(B),
            Some(json!({ "agent": B, "repo": REPO, "paths": ["docs/notes/a.md"] })),
        )
        .await;
    let b_lease_overlap = b_touch["overlaps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["via"] == "lease")
        .expect("B sees A's overlapping lease");
    assert_eq!(b_lease_overlap["agent"], A);
    assert_eq!(b_lease_overlap["task"], first_task);
    assert_eq!(b_lease_overlap["your_lease_earlier"], false);

    // An unleased third peer editing the file gets your_lease_earlier omitted (None).
    const C: &str = "t3:gamma";
    t.register(C, Some(REPO), None).await;
    let c_touch = t
        .ok(
            "POST",
            "/v1/touches",
            Some(C),
            Some(json!({ "agent": C, "repo": REPO, "paths": ["docs/notes/a.md"] })),
        )
        .await;
    let c_lease_overlap = c_touch["overlaps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["via"] == "lease" && o["agent"] == A)
        .expect("C sees A's lease");
    assert_eq!(c_lease_overlap["task"], first_task);
    assert!(c_lease_overlap.get("your_lease_earlier").is_none());

    // Re-leasing an expired row before the sweeper deletes it replaces the row with a fresh
    // created_at and a strictly newer id so same-millisecond tie-breaking preserves order.
    t.advance(lease_ttl() + TimeDelta::minutes(1));
    let now_after_expiry = start() + TimeDelta::minutes(9) + lease_ttl() + TimeDelta::minutes(1);
    let b_same_ms = lease_for(&t, B, &second_task, &["docs/notes/a.md"]).await;
    let b_same_ms_id = b_same_ms["leases"][0]["id"].as_i64().unwrap();
    let a_fresh = lease_for(&t, A, &first_task, &["docs/notes/a.md"]).await;
    assert_eq!(a_fresh["leases"][0]["created_at"], iso(now_after_expiry));
    assert!(
        a_fresh["leases"][0]["id"].as_i64().unwrap() > b_same_ms_id,
        "re-leasing an expired row must get a newer id than a peer's same-ms lease"
    );
    assert!(a_fresh.get("later_conflicts").is_none());

    // When a peer holds both an earlier live lease and a later live lease on overlapping globs,
    // POST /v1/touches orders peer leases by (created_at, id) so the earlier peer lease comes
    // first and is never masked by first_sight.
    let b_expired = lease_for(&t, B, &second_task, &["src/ordered.rs"]).await;
    let old_id = b_expired["leases"][0]["id"].as_i64().unwrap();
    t.advance(lease_ttl() + TimeDelta::minutes(1));
    let b_early = lease_for(&t, B, &second_task, &["src/**"]).await;
    let b_early_id = b_early["leases"][0]["id"].as_i64().unwrap();
    assert!(b_early_id > old_id);
    t.advance(TimeDelta::minutes(2));
    lease_for(&t, A, &first_task, &["src/ordered.rs"]).await;
    t.advance(TimeDelta::minutes(2));
    let b_later = lease_for(&t, B, &second_task, &["src/ordered.rs"]).await;
    assert!(b_later["leases"][0]["id"].as_i64().unwrap() > b_early_id);
    let a_ordered_touch = t
        .ok(
            "POST",
            "/v1/touches",
            Some(A),
            Some(json!({ "agent": A, "repo": REPO, "paths": ["src/ordered.rs"] })),
        )
        .await;
    let b_overlaps: Vec<&Value> = a_ordered_touch["overlaps"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|o| o["via"] == "lease" && o["agent"] == B)
        .collect();
    assert_eq!(b_overlaps.len(), 2, "{b_overlaps:?}");
    assert_eq!(
        b_overlaps[0]["your_lease_earlier"], false,
        "peer's genuinely earlier live lease must come first: {b_overlaps:?}"
    );
    assert_eq!(b_overlaps[1]["your_lease_earlier"], true);
}

#[tokio::test]
async fn list_leases_filters_by_board_repo_mine_agent_task_and_skips_expired() {
    const OTHER_REPO: &str = "github.com/acme/ops";
    let t = T::new();
    t.board("app", &[REPO]).await;
    t.board("ops", &[OTHER_REPO]).await;
    t.board("loose", &[]).await;
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(OTHER_REPO), None).await;
    let a_handle = t.ok("GET", &format!("/v1/agents/{A}"), None, None).await["handle"]
        .as_str()
        .unwrap()
        .to_owned();

    let app_task = t.task(A, "app", "App task").await;
    let loose_task = t.task(B, "loose", "Loose board task").await;

    // 1) Sentinel lease in app's repo with no task.
    let sentinel = lease(&t, A, &["main-merge"]).await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    t.advance(TimeDelta::seconds(5));
    // 2) Task lease in app's repo.
    let app_lease = lease_for(&t, A, &app_task, &["src/lib.rs"]).await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    t.advance(TimeDelta::seconds(5));
    // 3) Lease in OTHER_REPO for a task on the repo-less `loose` board.
    let loose_lease = t
        .ok(
            "POST",
            "/v1/leases",
            Some(B),
            Some(json!({
                "agent": B,
                "repo": OTHER_REPO,
                "globs": ["deploy/**"],
                "task": loose_task,
            })),
        )
        .await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    t.advance(TimeDelta::seconds(5));
    // 4) Short-lived lease that expires before our queries.
    t.ok(
        "POST",
        "/v1/leases",
        Some(B),
        Some(json!({
            "agent": B,
            "repo": REPO,
            "globs": ["docs/**"],
            "ttl_secs": 10,
        })),
    )
    .await;
    t.advance(TimeDelta::seconds(11));

    let ids = |v: &Value| -> Vec<i64> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|l| l["id"].as_i64().unwrap())
            .collect()
    };

    // Unfiltered: all active leases in seniority order (created_at, id); expired excluded.
    let all = t.ok("GET", "/v1/leases", None, None).await;
    assert_eq!(ids(&all), [sentinel, app_lease, loose_lease]);

    // By board: includes both repo-matched sentinel lease and task-matched lease.
    let app = t.ok("GET", "/v1/leases?board=app", None, None).await;
    assert_eq!(ids(&app), [sentinel, app_lease]);

    // Board with no repos still matches leases naming tasks on that board.
    let loose = t.ok("GET", "/v1/leases?board=loose", None, None).await;
    assert_eq!(ids(&loose), [loose_lease]);

    // Board matching OTHER_REPO includes leases in that repo even when their task is on another board.
    let ops = t.ok("GET", "/v1/leases?board=ops", None, None).await;
    assert_eq!(ids(&ops), [loose_lease]);

    // Unknown board returns 404.
    let (status, code, _) = t.fail("GET", "/v1/leases?board=missing", None, None).await;
    assert_eq!((status, code.as_str()), (404, "not_found"));

    // mine=true returns only the caller's leases; requires X-Board-Agent; rejects conflicting agent.
    let mine_a = t.ok("GET", "/v1/leases?mine=true", Some(A), None).await;
    assert_eq!(ids(&mine_a), [sentinel, app_lease]);
    let (status, _, _) = t.fail("GET", "/v1/leases?mine=true", None, None).await;
    assert_eq!(status, 400);
    let (status, code, _) = t
        .fail(
            "GET",
            &format!("/v1/leases?mine=true&agent={B}"),
            Some(A),
            None,
        )
        .await;
    assert_eq!((status, code.as_str()), (400, "invalid"));

    // By agent handle, task, and normalized repo URL.
    let by_handle = t
        .ok("GET", &format!("/v1/leases?agent={a_handle}"), None, None)
        .await;
    assert_eq!(ids(&by_handle), [sentinel, app_lease]);
    let by_task = t
        .ok("GET", &format!("/v1/leases?task={app_task}"), None, None)
        .await;
    assert_eq!(ids(&by_task), [app_lease]);
    let by_repo = t
        .ok(
            "GET",
            "/v1/leases?repo=https%3A%2F%2Fgithub.com%2Facme%2Fops.git",
            None,
            None,
        )
        .await;
    assert_eq!(ids(&by_repo), [loose_lease]);

    // Deleting a lease removes it immediately from GET /v1/leases.
    let (s, _) = t
        .call("DELETE", &format!("/v1/leases/{sentinel}"), Some(A), None)
        .await;
    assert_eq!(s.as_u16(), 204);
    let after = t.ok("GET", "/v1/leases?board=app", None, None).await;
    assert_eq!(ids(&after), [app_lease]);
}

#[tokio::test]
async fn delete_lease_is_idempotent_for_released_auto_released_and_expired_leases() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;

    // 1. Releasing an already-released lease returns 204 without duplicate events or error signals.
    let manual_id = lease(&t, A, &["src/manual.rs"]).await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    let (s, _) = t
        .call("DELETE", &format!("/v1/leases/{manual_id}"), Some(A), None)
        .await;
    assert_eq!(s.as_u16(), 204);
    let before_seq = t.count("SELECT MAX(seq) FROM events");
    let (s, _) = t
        .call("DELETE", &format!("/v1/leases/{manual_id}"), Some(A), None)
        .await;
    assert_eq!(s.as_u16(), 204);
    assert_eq!(
        t.count("SELECT MAX(seq) FROM events"),
        before_seq,
        "repeat delete of released lease must not emit a second lease_released event"
    );

    // 2. Releasing a lease auto-released on task_done returns 204 without duplicate events.
    let task_id = t.task(A, "factory", "Finish work").await;
    assert!(t.claim(A, &task_id).await.0.is_success());
    let task_lease_id = lease_for(&t, A, &task_id, &["src/task.rs"]).await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    assert!(t.done(A, &task_id, check(0)).await.0.is_success());
    assert_eq!(released(&t, &task_id).await.len(), 1);
    let (s, _) = t
        .call(
            "DELETE",
            &format!("/v1/leases/{task_lease_id}"),
            Some(A),
            None,
        )
        .await;
    assert_eq!(s.as_u16(), 204);
    assert_eq!(
        released(&t, &task_id).await.len(),
        1,
        "deleting an auto-released lease must not emit a second lease_released event"
    );

    // 3. Releasing an expired lease succeeds idempotently both before and after sweep_expired.
    let swept_id = lease(&t, A, &["src/swept.rs"]).await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    t.advance(lease_ttl() + TimeDelta::seconds(1));
    assert_eq!(sweep(&t), 1);
    let expired_before = t.count("SELECT COUNT(*) FROM events WHERE type = 'lease_expired'");
    let (s, _) = t
        .call("DELETE", &format!("/v1/leases/{swept_id}"), Some(A), None)
        .await;
    assert_eq!(s.as_u16(), 204);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM events WHERE type = 'lease_expired'"),
        expired_before
    );

    let unswept_id = lease(&t, A, &["src/unswept.rs"]).await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    t.advance(lease_ttl() + TimeDelta::seconds(1));
    let (s, _) = t
        .call("DELETE", &format!("/v1/leases/{unswept_id}"), Some(A), None)
        .await;
    assert_eq!(s.as_u16(), 204);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM events WHERE type = 'lease_expired'"),
        expired_before + 1,
        "deleting an unswept expired lease records lease_expired once"
    );
    assert_eq!(sweep(&t), 0, "sweeper must not see the cleaned-up row");
    let (s, _) = t
        .call("DELETE", &format!("/v1/leases/{unswept_id}"), Some(A), None)
        .await;
    assert_eq!(s.as_u16(), 204);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM events WHERE type = 'lease_expired'"),
        expired_before + 1
    );

    // 4. Releasing a nonexistent lease id succeeds idempotently for a registered agent.
    let (s, _) = t.call("DELETE", "/v1/leases/999999", Some(A), None).await;
    assert_eq!(s.as_u16(), 204);

    // None of the idempotent deletes above emitted an API error or feedback signal.
    assert_eq!(
        t.count("SELECT COUNT(*) FROM api_errors WHERE route = 'DELETE /v1/leases/{id}'"),
        0
    );

    // 5. Releasing another agent's live lease is still refused with 403 forbidden.
    let live_id = lease(&t, A, &["src/live.rs"]).await["leases"][0]["id"]
        .as_i64()
        .unwrap();
    let (status, code, _) = t
        .fail("DELETE", &format!("/v1/leases/{live_id}"), Some(B), None)
        .await;
    assert_eq!((status, code.as_str()), (403, "forbidden"));
    assert_eq!(
        t.count(&format!("SELECT COUNT(*) FROM leases WHERE id = {live_id}")),
        1
    );

    // 6. Unregistered callers still get 404 agent-not-registered.
    let (status, code, body) = t
        .fail("DELETE", "/v1/leases/999999", Some("t3:ghost"), None)
        .await;
    assert_eq!((status, code.as_str()), (404, "not_found"));
    assert!(
        body["message"]
            .as_str()
            .unwrap_or("")
            .contains("not registered"),
        "{body}"
    );
}

#[tokio::test]
async fn generic_parent_agent_lineage_suppresses_overlaps_across_non_t3_harnesses() {
    const ROOT: &str = "herder:root-1";
    const CHILD: &str = "acp:child-1";
    const GRANDCHILD: &str = "pi:grandchild-1";
    const SIBLING: &str = "opencode:sibling-1";

    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.ok(
        "POST",
        "/v1/agents",
        Some(ROOT),
        Some(json!({
            "id": ROOT,
            "runtime": "herder",
            "device": "mac",
            "repo": REPO,
            "branch": "main",
        })),
    )
    .await;
    for (id, runtime, parent) in [
        (CHILD, "acp", ROOT),
        (GRANDCHILD, "pi", CHILD),
        (SIBLING, "opencode", ROOT),
    ] {
        let reg = t
            .ok(
                "POST",
                "/v1/agents",
                Some(id),
                Some(json!({
                    "id": id,
                    "runtime": runtime,
                    "device": "mac",
                    "repo": REPO,
                    "branch": "main",
                    "parent_agent": parent,
                })),
            )
            .await;
        assert_eq!(reg["parent_agent"], parent);
    }

    // Re-registration omitting `parent_agent` preserves the stored parent.
    let refreshed = t
        .ok(
            "POST",
            "/v1/agents",
            Some(CHILD),
            Some(json!({
                "id": CHILD,
                "runtime": "acp",
                "device": "mac",
                "repo": REPO,
                "branch": "main",
            })),
        )
        .await;
    assert_eq!(refreshed["parent_agent"], ROOT);

    touch(&t, ROOT, &["src/lib.rs"]).await;
    lease(&t, ROOT, &["src/**"]).await;

    // Descendants across different harnesses do not conflict with their ancestor chain.
    assert_eq!(
        touch(&t, CHILD, &["src/lib.rs"]).await["overlaps"],
        json!([])
    );
    assert_eq!(
        lease(&t, CHILD, &["src/*.rs"]).await["conflicts"],
        json!([])
    );
    assert_eq!(
        touch(&t, GRANDCHILD, &["src/lib.rs"]).await["overlaps"],
        json!([])
    );
    assert_eq!(
        lease(&t, GRANDCHILD, &["src/lib.rs"]).await["conflicts"],
        json!([])
    );

    // Parallel sibling still conflicts with its sibling branch (CHILD + GRANDCHILD), not ROOT.
    let overlaps = touch(&t, SIBLING, &["src/lib.rs"]).await["overlaps"].clone();
    assert_eq!(agents_in(&overlaps), [CHILD, GRANDCHILD], "{overlaps}");
}

#[tokio::test]
async fn broad_lease_globs_emit_advisory_warning() {
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;

    // Top-level broad wildcards always emit an advisory warning.
    let broad = lease(&t, A, &["src/**", "**"]).await;
    let warn = broad["warning"].as_str().expect("broad glob warning");
    assert!(
        warn.contains("src/**") && warn.contains("**"),
        "expected broad globs named in warning: {warn}"
    );

    // A specific file lease produces no warning.
    let specific = lease(&t, B, &["crates/board-server/src/ops/leases.rs"]).await;
    assert!(
        specific.get("warning").is_none(),
        "specific file should not warn: {specific}"
    );

    // A depth-2 recursive glob without conflicts does not warn, but once it overlaps a peer
    // lease it emits an advisory warning to narrow to specific files.
    let clean_rec = lease(&t, A, &["infra/ci-egress/**"]).await;
    assert!(
        clean_rec.get("warning").is_none(),
        "non-conflicting depth-2 recursive glob should not warn: {clean_rec}"
    );
    let conflicting_rec = lease(&t, A, &["crates/board-server/**"]).await;
    let rec_warn = conflicting_rec["warning"]
        .as_str()
        .expect("conflicting depth-2 recursive glob should warn");
    assert!(
        rec_warn.contains("crates/board-server/**"),
        "expected recursive glob in warning: {rec_warn}"
    );
}

#[tokio::test]
async fn touch_overlaps_distinguish_same_checkout_from_other_worktrees_and_devices() {
    let t = T::new();
    let studio = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "studio" })),
        )
        .await
        .1;
    let studio_bearer = format!("Bearer {}", studio["token"].as_str().unwrap());

    let reg = |id: &'static str,
               device: &'static str,
               repo: &'static str,
               branch: Option<&'static str>,
               cwd: Option<&'static str>| {
        let t = &t;
        let studio_bearer = studio_bearer.clone();
        async move {
            let mut body = json!({
                "id": id,
                "runtime": "claude",
                "device": device,
                "repo": repo,
            });
            if let Some(b) = branch {
                body["branch"] = json!(b);
            }
            if let Some(c) = cwd {
                body["cwd"] = json!(c);
            }
            if device == "mac" {
                t.ok("POST", "/v1/agents", Some(id), Some(body)).await;
            } else {
                let (s, v) = t
                    .send(
                        "POST",
                        "/v1/agents",
                        &[
                            ("authorization", studio_bearer.as_str()),
                            ("x-board-agent", id),
                        ],
                        Some(body),
                    )
                    .await;
                assert!(s.is_success(), "{s} {v}");
            }
        }
    };

    const MAIN_A: &str = "t3:main-a";
    const SAME_SUBDIR: &str = "t3:same-subdir";
    const OTHER_WT: &str = "t3:other-wt";
    const NESTED_WT: &str = "t3:nested-wt";
    const DETACHED_WT: &str = "t3:detached-wt";
    const OTHER_DEV: &str = "t3:other-dev";
    const FOREIGN_PEER: &str = "t3:foreign-peer";

    reg(MAIN_A, "mac", REPO, Some("main"), Some("/Users/dev/app")).await;
    reg(
        SAME_SUBDIR,
        "mac",
        REPO,
        Some("main"),
        Some("/Users/dev/app/crates/board"),
    )
    .await;
    reg(
        OTHER_WT,
        "mac",
        REPO,
        Some("task/app-42"),
        Some("/Users/dev/.local/share/agent-board/worktrees/app/run-42"),
    )
    .await;
    reg(
        NESTED_WT,
        "mac",
        REPO,
        None,
        Some("/Users/dev/app/.claude/worktrees/shijing"),
    )
    .await;
    reg(
        DETACHED_WT,
        "mac",
        REPO,
        None,
        Some("/Users/dev/app-wt-detached"),
    )
    .await;
    reg(
        OTHER_DEV,
        "studio",
        REPO,
        Some("main"),
        Some("/Users/dev/app"),
    )
    .await;
    reg(
        FOREIGN_PEER,
        "mac",
        "github.com/acme/other",
        Some("other-branch"),
        Some("/Users/dev/other"),
    )
    .await;

    // Each peer both leases and edits `src/lib.rs` in `REPO`.
    for peer in [SAME_SUBDIR, OTHER_WT, NESTED_WT, DETACHED_WT, FOREIGN_PEER] {
        t.ok(
            "POST",
            "/v1/leases",
            Some(peer),
            Some(json!({ "agent": peer, "repo": REPO, "globs": ["src/lib.rs"] })),
        )
        .await;
        t.ok(
            "POST",
            "/v1/touches",
            Some(peer),
            Some(json!({ "agent": peer, "repo": REPO, "paths": ["src/lib.rs"] })),
        )
        .await;
    }
    for (path, body) in [
        (
            "/v1/leases",
            json!({ "agent": OTHER_DEV, "repo": REPO, "globs": ["src/lib.rs"] }),
        ),
        (
            "/v1/touches",
            json!({ "agent": OTHER_DEV, "repo": REPO, "paths": ["src/lib.rs"] }),
        ),
    ] {
        let (s, v) = t
            .send(
                "POST",
                path,
                &[
                    ("authorization", studio_bearer.as_str()),
                    ("x-board-agent", OTHER_DEV),
                ],
                Some(body),
            )
            .await;
        assert!(s.is_success(), "{s} {v}");
    }

    let answer = t
        .ok(
            "POST",
            "/v1/touches",
            Some(MAIN_A),
            Some(json!({ "agent": MAIN_A, "repo": REPO, "paths": ["src/lib.rs"] })),
        )
        .await;
    let overlaps = answer["overlaps"].as_array().unwrap();

    let find = |agent: &str, via: &str| -> &Value {
        overlaps
            .iter()
            .find(|o| o["agent"] == agent && o["via"] == via)
            .unwrap_or_else(|| panic!("missing overlap for {agent}/{via} in {overlaps:?}"))
    };

    for via in ["touch", "lease"] {
        // Subdirectory of the same checkout -> same checkout (other_checkout omitted).
        let same = find(SAME_SUBDIR, via);
        assert!(
            same.get("other_checkout").is_none(),
            "{via} same-checkout subdir should omit other_checkout: {same}"
        );
        assert_eq!(same["branch"], "main");

        // Separate worktree with another branch -> other_checkout = true + peer branch.
        let other = find(OTHER_WT, via);
        assert_eq!(other["other_checkout"], true, "{via}: {other}");
        assert_eq!(other["branch"], "task/app-42", "{via}: {other}");

        // Nested `.claude/worktrees/...` even with detached HEAD -> other_checkout = true.
        let nested = find(NESTED_WT, via);
        assert_eq!(nested["other_checkout"], true, "{via}: {nested}");
        assert!(nested.get("branch").is_none(), "{via}: {nested}");

        // Disjoint worktree with detached HEAD -> other_checkout = true.
        let detached = find(DETACHED_WT, via);
        assert_eq!(detached["other_checkout"], true, "{via}: {detached}");

        // Different device with identical path and branch -> other_checkout = true.
        let other_dev = find(OTHER_DEV, via);
        assert_eq!(other_dev["other_checkout"], true, "{via}: {other_dev}");
        assert_eq!(other_dev["branch"], "main", "{via}: {other_dev}");

        // Same-device peer registered on a different repo -> conservative same-checkout,
        // and never reports the unrelated repo's branch name.
        let foreign = find(FOREIGN_PEER, via);
        assert!(
            foreign.get("other_checkout").is_none(),
            "{via} foreign-repo peer on same device should stay conservative: {foreign}"
        );
        assert!(
            foreign.get("branch").is_none(),
            "{via} foreign-repo peer must not attach unrelated branch: {foreign}"
        );
    }
}
