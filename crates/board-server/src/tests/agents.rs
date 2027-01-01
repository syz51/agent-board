use board_proto::Timestamp;
use chrono::TimeDelta;
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{REPO, T, defaults};
use crate::auth::hex;

#[tokio::test]
async fn registration_is_idempotent_and_handles_are_stable() {
    let t = T::new();
    let first = t
        .register(
            "t3:alpha",
            Some("git@github.com:example/app.git"),
            Some("main"),
        )
        .await;
    assert_eq!(first["repo"], REPO);
    assert_eq!(first["state"], "running");
    let digest = hex(&Sha256::digest(b"t3:alpha"));
    assert_eq!(first["handle"], format!("t3:{}", &digest[..4]));

    t.advance(TimeDelta::minutes(5));
    let again = t.register("t3:alpha", Some(REPO), Some("feature")).await;
    assert_eq!(again["handle"], first["handle"]);
    assert_eq!(again["branch"], "feature");
    assert_ne!(again["last_seen"], first["last_seen"]);
    assert_eq!(again["created_at"], first["created_at"]);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM events WHERE type = 'agent_registered'"),
        2,
        "a new agent and a branch change are recorded"
    );
    t.register("t3:alpha", Some(REPO), Some("feature")).await;
    assert_eq!(
        t.count("SELECT COUNT(*) FROM events WHERE type = 'agent_registered'"),
        2
    );
}

#[tokio::test]
async fn handles_grow_until_unique() {
    let t = T::new();
    let id = "claude:session-1";
    let digest = hex(&Sha256::digest(id.as_bytes()));
    // Occupy the 4- and 5-character handles this id would get.
    t.register("claude:other-1", None, None).await;
    t.register("claude:other-2", None, None).await;
    t.exec(&format!(
        "UPDATE agents SET handle = 'claude:{}' WHERE id = 'claude:other-1';
         UPDATE agents SET handle = 'claude:{}' WHERE id = 'claude:other-2';",
        &digest[..4],
        &digest[..5]
    ));
    let agent = t.register(id, None, None).await;
    assert_eq!(agent["handle"], format!("claude:{}", &digest[..6]));
    let codex = t.register("codex:abc", None, None).await;
    assert!(codex["handle"].as_str().unwrap().starts_with("codex:"));
}

#[tokio::test]
async fn forks_start_without_tasks_and_join_repo_boards() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    let parent = t.register("t3:parent", Some(REPO), None).await;
    assert_eq!(parent["boards"], json!(["factory"]));
    let id = t.task("t3:parent", "factory", "Parent work").await;
    assert!(t.claim("t3:parent", &id).await.0.is_success());
    let fork = t
        .ok(
            "POST",
            "/v1/agents",
            Some("t3:child"),
            Some(json!({
                "id": "t3:child", "runtime": "claude", "device": "mac", "repo": REPO,
                "forked_from": "t3:parent",
            })),
        )
        .await;
    assert_eq!(fork["forked_from"], "t3:parent");
    let mine = t
        .ok("GET", "/v1/tasks?mine=true", Some("t3:child"), None)
        .await;
    assert_eq!(mine, json!([]));
    let listed = t
        .ok("GET", "/v1/agents?board=factory&state=running", None, None)
        .await;
    assert_eq!(listed.as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn handoffs_are_replaced_whole_with_versions() {
    let t = T::new();
    let a = "t3:alpha";
    t.register(a, None, None).await;
    let path = format!("/v1/agents/{a}/handoff");
    let (s, _) = t.call("GET", &path, Some(a), None).await;
    assert_eq!(s.as_u16(), 404);
    let h = t
        .ok(
            "PUT",
            &path,
            Some(a),
            Some(json!({ "now": "parsing", "next": "run tests" })),
        )
        .await;
    assert_eq!(
        (h["version"].as_i64(), h["blockers"].as_str()),
        (Some(1), Some(""))
    );
    let (s, v) = t
        .call(
            "PUT",
            &path,
            Some(a),
            Some(json!({ "now": "x", "next": "y" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("version_conflict"))
    );
    let h = t
        .ok(
            "PUT",
            &path,
            Some(a),
            Some(json!({ "now": "testing", "next": "push", "version": 1 })),
        )
        .await;
    assert_eq!(h["version"], 2);
    assert_eq!(t.ok("GET", &path, None, None).await["now"], "testing");
    // Safety ceilings: now takes 4,000 characters and next/blockers take 2,000.
    assert_eq!(
        (defaults().handoff_now_chars, defaults().handoff_field_chars),
        (4000, 2000)
    );
    let h = t
        .ok(
            "PUT",
            &path,
            Some(a),
            Some(json!({
                "now": "x".repeat(4000),
                "next": "y".repeat(2000),
                "blockers": "z".repeat(2000),
                "version": 2,
            })),
        )
        .await;
    assert_eq!(h["version"], 3);
    for (field, len) in [("now", 4001), ("next", 2001), ("blockers", 2001)] {
        let mut body = json!({ "now": "x", "next": "y", "version": 3 });
        body[field] = json!("x".repeat(len));
        let (s, v) = t.call("PUT", &path, Some(a), Some(body)).await;
        assert_eq!(s.as_u16(), 400, "{field}");
        assert_eq!(
            v["message"],
            format!("{field} is {len} characters; the limit is {}", len - 1)
        );
    }
}

#[tokio::test]
async fn handoffs_carry_the_agents_last_change() {
    let t = T::new();
    let (a, b) = ("t3:alpha", "t3:beta");
    t.register(a, Some(REPO), None).await;
    t.register(b, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;
    let task = t.task(a, "factory", "Parse it").await;
    assert!(t.claim(a, &task).await.0.is_success());
    let path = format!("/v1/agents/{a}/handoff");
    let put = |now: &str| json!({ "now": now, "next": "y" });
    t.advance(TimeDelta::minutes(1));
    let h = t.ok("PUT", &path, Some(a), Some(put("claimed"))).await;
    // Changes older than the handoff are covered by it.
    let written_at = h["updated_at"].clone();
    assert_eq!(h["last_change_at"], written_at, "{h}");

    // Presence, other agents' changes, and the agent's own notes, new tasks, leases and
    // updates of tasks that are not its own leave the handoff as true as it was.
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "POST",
        &format!("/v1/agents/{a}/state"),
        Some(a),
        Some(json!({ "state": "idle" })),
    )
    .await;
    t.register(a, Some(REPO), None).await;
    for agent in [a, b] {
        t.ok(
            "POST",
            &format!("/v1/tasks/{task}/notes"),
            Some(agent),
            Some(json!({ "agent": agent, "kind": "note", "text": "note: more" })),
        )
        .await;
    }
    let found = t.task(a, "factory", "Found work").await;
    let (s, v) = t.patch(a, &found, json!({ "priority": "p3" })).await;
    assert!(s.is_success(), "{v}");
    // A rank places its own task and changes nothing of it.
    let (s, v) = t.patch(a, &task, json!({ "rank": 1 })).await;
    assert_eq!((s.as_u16(), &v["rank"]), (200, &json!(1)), "{v}");
    let h = t.ok("GET", &path, None, None).await;
    assert_eq!(h["last_change_at"], written_at);

    // File edits soon after the handoff belong to the next step: it stays current.
    let touch = || {
        t.ok(
            "POST",
            "/v1/touches",
            Some(a),
            Some(json!({ "agent": a, "repo": REPO, "paths": ["src/lib.rs"] })),
        )
    };
    t.advance(crate::store::handoff_files_grace() - TimeDelta::minutes(2));
    touch().await;
    let h = t.ok("GET", &path, None, None).await;
    assert_eq!(h["last_change_at"], written_at);
    // Edits later than that make it stale, dated on the server's clock.
    t.advance(TimeDelta::minutes(2));
    touch().await;
    let h = t.ok("GET", &path, None, None).await;
    let touched_at =
        super::iso(super::start() + TimeDelta::minutes(2) + crate::store::handoff_files_grace());
    assert_eq!(h["last_change_at"], touched_at.as_str());
    assert!(h["last_change_at"].as_str() > h["updated_at"].as_str());

    // A change to the state of the agent's work makes a new handoff stale at once.
    let h = t
        .ok(
            "PUT",
            &path,
            Some(a),
            Some(json!({ "now": "edited", "next": "y", "version": 1 })),
        )
        .await;
    assert_eq!(h["last_change_at"], h["updated_at"]);
    t.advance(TimeDelta::minutes(1));
    let (s, v) = t.patch(a, &task, json!({ "priority": "p3" })).await;
    assert!(s.is_success(), "{v}");
    let h = t.ok("GET", &path, None, None).await;
    assert!(h["last_change_at"].as_str() > h["updated_at"].as_str());
    let version = h["version"].clone();
    let h = t
        .ok(
            "PUT",
            &path,
            Some(a),
            Some(json!({ "now": "updated", "next": "y", "version": version })),
        )
        .await;
    assert_eq!(h["last_change_at"], h["updated_at"]);
    t.advance(TimeDelta::minutes(1));
    let (s, v) = t.done(a, &task, super::check(0)).await;
    assert!(s.is_success(), "{v}");
    let h = t.ok("GET", &path, None, None).await;
    assert!(h["last_change_at"].as_str() > h["updated_at"].as_str());

    // An agent that changed nothing has a current handoff, dated as the handoff is.
    let path = format!("/v1/agents/{b}/handoff");
    let h = t.ok("PUT", &path, Some(b), Some(put("idle"))).await;
    assert_eq!(h["last_change_at"], h["updated_at"]);
}

#[tokio::test]
async fn ended_agents_release_file_leases_and_keep_the_coordinator_lease() {
    let t = T::new();
    let a = "t3:alpha";
    t.register(a, Some(REPO), None).await;
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({
            "slug": "auto", "title": "Auto", "autopilot": true,
        })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/leases",
        Some(a),
        Some(json!({
            "agent": a, "repo": REPO, "globs": ["src/**"],
        })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/auto/coordinator",
        Some(a),
        Some(json!({
            "device": "mac", "agent": a,
        })),
    )
    .await;
    let ended = t
        .ok(
            "POST",
            &format!("/v1/agents/{a}/state"),
            Some(a),
            Some(json!({ "state": "ended" })),
        )
        .await;
    assert_eq!(ended["state"], "ended");
    assert_eq!(t.count("SELECT COUNT(*) FROM leases"), 0);
    // T3 ends an idle session while its thread lives on: the coordinator lease runs on
    // until the daemon renews or releases it, or it expires.
    let coordinator =
        async || t.ok("GET", "/v1/boards/auto", None, None).await["coordinator"].clone();
    assert_eq!(coordinator().await, json!(a));
    let events = t.ok("GET", "/v1/events?board=auto", None, None).await["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "board_updated")
        .count();
    assert_eq!(events, 1, "only the claim: ending changes no coordinator");
    t.advance(TimeDelta::minutes(46));
    assert_eq!(coordinator().await, json!(null), "not renewed while ended");
    let (s, _) = t
        .call(
            "POST",
            &format!("/v1/agents/{a}/state"),
            Some(a),
            Some(json!({
                "state": "idle", "paused_until": "2026-11-07T00:00:00Z",
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 400);
}

#[tokio::test]
async fn re_registration_keeps_the_title_and_native_ids_it_leaves_out() {
    let t = T::new();
    t.ok(
        "POST",
        "/v1/agents",
        Some("t3:lead"),
        Some(json!({
            "id": "t3:lead", "runtime": "claude", "device": "mac", "title": "factory coordinator",
            "repo": REPO, "native_ids": { "t3_thread": "thread-1" },
        })),
    )
    .await;
    // The session-start hook sends no title and only the session id.
    let again = t
        .ok(
            "POST",
            "/v1/agents",
            Some("t3:lead"),
            Some(json!({
                "id": "t3:lead", "runtime": "claude", "device": "mac", "repo": REPO,
                "native_ids": { "claude_session": "session-1" },
            })),
        )
        .await;
    assert_eq!(again["title"], "factory coordinator");
    assert_eq!(
        again["native_ids"],
        json!({ "claude_session": "session-1", "t3_thread": "thread-1" })
    );
    // A sent title replaces it; repo, branch and cwd describe the present, so they clear.
    let renamed = t
        .ok(
            "POST",
            "/v1/agents",
            Some("t3:lead"),
            Some(json!({ "id": "t3:lead", "runtime": "claude", "device": "mac", "title": "renamed" })),
        )
        .await;
    assert_eq!(renamed["title"], "renamed");
    assert_eq!(renamed["repo"], json!(null));
}

#[tokio::test]
async fn a_boards_coordinator_keeps_its_title_against_a_workers_registration() {
    let t = T::new();
    let a = "t3:lead";
    let register = async |role: &str, title: &str| {
        t.ok(
            "POST",
            "/v1/agents",
            Some(a),
            Some(json!({
                "id": a, "runtime": "claude", "device": "mac", "role": role, "title": title,
                "repo": REPO, "native_ids": { "t3_link": format!("https://t3.example.test/{}", title.replace(' ', "-")) },
            })),
        )
        .await
    };
    // Before it coordinates, the thread's own title (the hooks') wins.
    assert_eq!(
        register("worker", "Fix the parser").await["title"],
        "Fix the parser"
    );
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({ "slug": "auto", "title": "Auto", "autopilot": true })),
    )
    .await;
    // The daemon registers its coordinator with the board's name, then claims the lease.
    assert_eq!(
        register("coordinator", "auto coordinator").await["title"],
        "auto coordinator"
    );
    t.ok(
        "POST",
        "/v1/boards/auto/coordinator",
        Some(a),
        Some(json!({ "device": "mac", "agent": a })),
    )
    .await;
    // The hooks register it as a worker with the thread's title: role and title stay, the
    // rest is taken.
    let hooked = register("worker", "Renamed by T3").await;
    assert_eq!(
        (&hooked["role"], &hooked["title"]),
        (&json!("coordinator"), &json!("auto coordinator"))
    );
    assert_eq!(
        hooked["native_ids"]["t3_link"],
        "https://t3.example.test/Renamed-by-T3"
    );
}

#[tokio::test]
async fn a_workers_registration_between_the_daemons_and_its_claim_keeps_the_coordinator_title() {
    let t = T::new();
    let a = "t3:lead";
    let register = async |role: &str, title: &str| {
        t.ok(
            "POST",
            "/v1/agents",
            Some(a),
            Some(json!({
                "id": a, "runtime": "claude", "device": "mac", "role": role, "title": title,
                "repo": REPO,
            })),
        )
        .await
    };
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({ "slug": "auto", "title": "Auto", "autopilot": true })),
    )
    .await;
    register("coordinator", "auto coordinator").await;
    // The thread's session-start hook lands before the daemon claims the lease.
    assert_eq!(
        register("worker", "Thread title").await["title"],
        "auto coordinator"
    );
    let claimed = t
        .ok(
            "POST",
            "/v1/boards/auto/coordinator",
            Some(a),
            Some(json!({ "device": "mac", "agent": a })),
        )
        .await;
    assert_eq!(claimed["coordinator"], a);
    let agent = register("worker", "Thread title").await;
    assert_eq!(
        (&agent["role"], &agent["title"]),
        (&json!("coordinator"), &json!("auto coordinator"))
    );
}

#[tokio::test]
async fn a_t3_link_must_be_an_https_link() {
    let t = T::new();
    for link in [
        "javascript:alert(1)",
        "http://t3.example.test/x",
        "https://",
        "https://a b",
    ] {
        let (s, v) = t
            .call(
                "POST",
                "/v1/agents",
                Some("t3:alpha"),
                Some(json!({
                    "id": "t3:alpha", "runtime": "claude", "device": "mac",
                    "native_ids": { "t3_link": link },
                })),
            )
            .await;
        assert_eq!(s, 400, "{link}: {v}");
        assert!(v["message"].as_str().unwrap().contains("t3_link"), "{v}");
    }
    let ok = t
        .ok(
            "POST",
            "/v1/agents",
            Some("t3:alpha"),
            Some(json!({
                "id": "t3:alpha", "runtime": "claude", "device": "mac",
                "native_ids": { "t3_link": "https://t3.example.test/thread-1" },
            })),
        )
        .await;
    assert_eq!(
        ok["native_ids"]["t3_link"],
        "https://t3.example.test/thread-1"
    );
}

#[tokio::test]
async fn devices_register_agents_only_as_themselves() {
    let t = T::new();
    let body = json!({ "id": "t3:alpha", "runtime": "claude", "device": "laptop" });
    let (code, kind, v) = t
        .fail("POST", "/v1/agents", Some("t3:alpha"), Some(body.clone()))
        .await;
    assert_eq!((code, kind.as_str()), (403, "forbidden"), "{v}");
    assert!(v["next"].as_str().unwrap().contains("device=mac"), "{v}");
    assert_eq!(t.count("SELECT count(*) FROM agents"), 0);

    // The user may register an agent for any device.
    let bearer = format!("Bearer {}", t.user_token);
    let (s, v) = t
        .send(
            "POST",
            "/v1/agents",
            &[
                ("authorization", bearer.as_str()),
                ("x-board-agent", "t3:alpha"),
            ],
            Some(body),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["device"], "laptop");
}

#[tokio::test]
async fn board_listings_leave_out_agents_unseen_for_more_than_a_week() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    let (coord, crashed, gone, limited) = ("t3:coord", "t3:crashed", "t3:gone", "t3:limited");
    let (seen, stopped, waiting) = ("t3:seen", "t3:stopped", "t3:waiting");
    for agent in [coord, crashed, gone, limited, seen, stopped, waiting] {
        t.register(agent, Some(REPO), None).await;
    }
    let set = |agent: &'static str, body: serde_json::Value| {
        let t = &t;
        async move {
            t.ok(
                "POST",
                &format!("/v1/agents/{agent}/state"),
                Some(agent),
                Some(body),
            )
            .await;
        }
    };
    // `crashed` stays running: a session that dies never sends `ended`.
    set(gone, json!({ "state": "ended" })).await;
    // A weekly usage limit: the reset comes after a week of silence. `stopped` waits for
    // it too, though T3 has ended its session; `waiting` has no reset, so waits for the user.
    let reset = (t.state.now() + TimeDelta::days(8)).to_rfc3339();
    for agent in [limited, stopped] {
        set(agent, json!({ "state": "paused", "paused_until": reset })).await;
    }
    set(stopped, json!({ "state": "ended" })).await;
    set(waiting, json!({ "state": "paused" })).await;
    // The daemon renews a coordinator lease without marking the agent seen.
    let lease_until = (t.state.now() + TimeDelta::days(30)).timestamp_millis();
    t.exec(&format!(
        "UPDATE boards SET coordinator = '{coord}', coordinator_device = 'mac', \
         coordinator_expires_at = {lease_until} WHERE slug = 'factory'"
    ));
    // Sorted by id: the server orders agents by handle, a hash.
    let listed = |path: &'static str| {
        let t = &t;
        async move {
            let agents = t.ok("GET", path, None, None).await;
            let mut ids = agents
                .as_array()
                .unwrap()
                .iter()
                .map(|a| a["id"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            ids.sort();
            ids
        }
    };
    t.advance(TimeDelta::days(7) - TimeDelta::minutes(1));
    set(seen, json!({ "state": "idle" })).await;
    assert_eq!(
        listed("/v1/agents?board=factory").await,
        [coord, crashed, gone, limited, seen, stopped, waiting]
    );

    // Past a week unseen agents drop out of listings whatever their state, also for a
    // state filter. Kept are the one seen since, those waiting for a reset still ahead or
    // for the user, and the coordinator holding the lease. Asking for ended agents still
    // lists them all, and they stay members of the board.
    t.advance(TimeDelta::minutes(2));
    assert_eq!(
        listed("/v1/agents?board=factory").await,
        [coord, limited, seen, stopped, waiting]
    );
    assert_eq!(
        listed("/v1/agents?board=factory&state=running").await,
        [coord]
    );
    assert_eq!(
        listed("/v1/agents?board=factory&state=paused").await,
        [limited, waiting]
    );
    assert_eq!(
        listed("/v1/agents?board=factory&state=ended").await,
        [gone, stopped]
    );
    // Without a board the listing stays complete: clients use it to name agents.
    assert_eq!(
        listed("/v1/agents").await,
        [coord, crashed, gone, limited, seen, stopped, waiting]
    );
    for agent in [crashed, gone] {
        let agent = t
            .ok("GET", &format!("/v1/agents/{agent}"), None, None)
            .await;
        assert_eq!(agent["boards"], json!(["factory"]));
    }

    // Once the reset has passed, the agents that waited for it drop out too; so does the
    // coordinator once its lease has lapsed.
    t.advance(TimeDelta::days(1));
    assert_eq!(
        listed("/v1/agents?board=factory").await,
        [coord, seen, waiting]
    );
    t.exec("UPDATE boards SET coordinator_expires_at = 0 WHERE slug = 'factory'");
    assert_eq!(listed("/v1/agents?board=factory").await, [seen, waiting]);

    // Any newer sign of life brings an agent back: a state update or a registration.
    set(crashed, json!({ "state": "idle" })).await;
    t.register(gone, Some(REPO), None).await;
    assert_eq!(
        listed("/v1/agents?board=factory").await,
        [crashed, gone, seen, waiting]
    );
}

#[tokio::test]
async fn an_ended_agent_that_calls_again_is_running_again() {
    let t = T::new();
    let a = "t3:alpha";
    t.register(a, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;
    let path = format!("/v1/agents/{a}/state");
    let ended = json!({ "state": "ended" });
    t.ok("POST", &path, Some(a), Some(ended.clone())).await;
    // Ending again, as a second end-of-session hook does, changes nothing.
    t.ok("POST", &path, Some(a), Some(ended)).await;
    let changes = "SELECT COUNT(*) FROM events WHERE type = 'agent_state_changed'";
    assert_eq!(t.count(changes), 1);

    // Any call by the ended agent marks it running, announced once.
    t.task(a, "factory", "Still working").await;
    t.task(a, "factory", "And more").await;
    let agent = t.ok("GET", &format!("/v1/agents/{a}"), None, None).await;
    assert_eq!(agent["state"], "running", "{agent}");
    assert_eq!(t.count(changes), 2);
    assert_eq!(
        t.strings(
            "SELECT json_extract(payload, '$.from') || '>' || json_extract(payload, '$.to') \
             FROM events WHERE type = 'agent_state_changed' ORDER BY seq DESC LIMIT 1"
        ),
        ["ended>running"]
    );
    // A device claiming the coordinator lease for an ended agent is no sign of it working.
    t.ok("POST", &path, Some(a), Some(json!({ "state": "ended" })))
        .await;
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({ "slug": "auto", "title": "Auto", "autopilot": true })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/auto/coordinator",
        Some(a),
        Some(json!({ "device": "mac", "agent": a })),
    )
    .await;
    let agent = t.ok("GET", &format!("/v1/agents/{a}"), None, None).await;
    assert_eq!(agent["state"], "ended", "{agent}");
}

#[tokio::test]
async fn registering_an_agent_that_is_not_running_announces_it_running() {
    let t = T::new();
    let a = "t3:alpha";
    t.register(a, Some(REPO), None).await;
    let path = format!("/v1/agents/{a}/state");
    let changes = "SELECT COUNT(*) FROM events WHERE type = 'agent_state_changed'";
    let last = "SELECT json_extract(payload, '$.from') || '>' || json_extract(payload, '$.to') \
                FROM events WHERE type = 'agent_state_changed' ORDER BY seq DESC LIMIT 1";
    // Registering a running agent again is no state change.
    t.register(a, Some(REPO), None).await;
    assert_eq!(t.count(changes), 0);

    // A T3 thread resumed after its idle session was closed registers on session start:
    // running again, announced once.
    t.ok("POST", &path, Some(a), Some(json!({ "state": "ended" })))
        .await;
    t.register(a, Some(REPO), None).await;
    t.register(a, Some(REPO), None).await;
    let agent = t.ok("GET", &format!("/v1/agents/{a}"), None, None).await;
    assert_eq!(agent["state"], "running", "{agent}");
    assert_eq!(t.count(changes), 2);
    assert_eq!(t.strings(last), ["ended>running"]);

    let until = (t.state.now() + TimeDelta::hours(6)).to_rfc3339();
    t.ok(
        "POST",
        &path,
        Some(a),
        Some(json!({ "state": "paused", "paused_until": until })),
    )
    .await;
    t.register(a, Some(REPO), None).await;
    assert_eq!(t.count(changes), 4);
    assert_eq!(t.strings(last), ["paused>running"]);
}

#[tokio::test]
async fn a_usage_limit_outlasts_the_session_that_stopped_on_it() {
    let t = T::new();
    let a = "t3:limited";
    t.register(a, Some(REPO), None).await;
    let path = format!("/v1/agents/{a}/state");
    let agent = format!("/v1/agents/{a}");
    let last_until = "SELECT json_extract(payload, '$.to') || ' ' || \
                      COALESCE(json_extract(payload, '$.paused_until'), '-') \
                      FROM events WHERE type = 'agent_state_changed' ORDER BY seq DESC LIMIT 1";
    let reset = t.state.now() + TimeDelta::hours(6);
    t.ok(
        "POST",
        &path,
        Some(a),
        Some(json!({ "state": "paused", "paused_until": reset.to_rfc3339() })),
    )
    .await;

    // T3 closes the idle session: ended, still waiting for the reset, and announced so.
    t.advance(TimeDelta::minutes(30));
    t.ok("POST", &path, Some(a), Some(json!({ "state": "ended" })))
        .await;
    let ended = t.ok("GET", &agent, None, None).await;
    assert_eq!(ended["state"], "ended", "{ended}");
    let kept: Timestamp = serde_json::from_value(ended["paused_until"].clone()).unwrap();
    assert_eq!(kept, reset);
    let row = t.strings(last_until);
    let (to, until) = row[0].split_once(' ').unwrap();
    assert_eq!(to, "ended");
    assert_eq!(
        serde_json::from_value::<Timestamp>(json!(until)).unwrap(),
        reset
    );

    // A second session end keeps it too; once the reset is past, an end clears it.
    t.ok("POST", &path, Some(a), Some(json!({ "state": "ended" })))
        .await;
    let again = t.ok("GET", &agent, None, None).await;
    assert_eq!(again["paused_until"], ended["paused_until"], "{again}");
    t.advance(TimeDelta::hours(6));
    t.ok("POST", &path, Some(a), Some(json!({ "state": "ended" })))
        .await;
    let past = t.ok("GET", &agent, None, None).await;
    assert!(past["paused_until"].is_null(), "{past}");

    // Resumed: a session start clears the reset.
    t.ok(
        "POST",
        &path,
        Some(a),
        Some(json!({ "state": "paused", "paused_until": (t.state.now() + TimeDelta::hours(1)).to_rfc3339() })),
    )
    .await;
    t.ok("POST", &path, Some(a), Some(json!({ "state": "ended" })))
        .await;
    t.register(a, Some(REPO), None).await;
    let resumed = t.ok("GET", &agent, None, None).await;
    assert_eq!(resumed["state"], "running", "{resumed}");
    assert!(resumed["paused_until"].is_null(), "{resumed}");
}

#[tokio::test]
async fn task_detail_names_each_agent_it_mentions_by_handle() {
    let t = T::new();
    let long = "t3:thread:delegated-task:command-abc";
    let registered = t.register(long, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;
    let task = t.task(long, "factory", "Delegated work").await;
    t.claim(long, &task).await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{task}/notes"),
        Some(long),
        Some(json!({ "agent": long, "kind": "note", "text": "note: started" })),
    )
    .await;
    let detail = t.ok("GET", &format!("/v1/tasks/{task}"), None, None).await;
    assert_eq!(
        detail["handles"],
        json!({ long: registered["handle"] }),
        "{detail}"
    );
    // A handle copied from task_show works where an agent id is expected.
    let handle = registered["handle"].as_str().unwrap();
    let listed = t
        .ok("GET", &format!("/v1/tasks?owner={handle}"), None, None)
        .await;
    assert_eq!(listed[0]["id"], task.as_str(), "{listed}");
    // A listed task names its owner's handle.
    assert_eq!(listed[0]["owner_handle"], registered["handle"], "{listed}");
    let peer = "t3:peer";
    let peer_handle = t.register(peer, Some(REPO), None).await["handle"].clone();
    let (status, v) = t.patch(long, &task, json!({ "owner": peer_handle })).await;
    assert!(status.is_success(), "{v}");
    assert_eq!(v["owner"], peer, "{v}");
}

#[tokio::test]
async fn the_sweep_ends_a_session_left_marked_running_for_an_hour_unseen() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    let (gone, idle) = ("t3:gone", "t3:idle");
    t.register(gone, Some(REPO), Some("main")).await;
    t.register(idle, Some(REPO), Some("main")).await;
    let started = t.state.now();
    t.ok(
        "POST",
        "/v1/leases",
        Some(gone),
        Some(json!({ "agent": gone, "repo": REPO, "globs": ["src/**"] })),
    )
    .await;
    let path = format!("/v1/agents/{idle}/state");
    t.ok("POST", &path, Some(idle), Some(json!({ "state": "idle" })))
        .await;

    // Not yet: an hour unseen is the span.
    t.advance(TimeDelta::minutes(59));
    assert_eq!(t.end_unseen(), 0);
    assert_eq!(t.state_of(gone), "running");

    // Its session stopped without the end hook: it ends, and an idle one is left alone.
    t.advance(TimeDelta::minutes(2));
    assert_eq!(t.end_unseen(), 1);
    assert_eq!([gone, idle].map(|a| t.state_of(a)), ["ended", "idle"]);
    let leases = format!("SELECT COUNT(*) FROM leases WHERE agent = '{gone}'");
    assert_eq!(t.count(&leases), 0);
    let ended: Vec<serde_json::Value> = t
        .strings(&format!(
            "SELECT payload FROM events WHERE type = 'agent_state_changed' AND actor = '{gone}'"
        ))
        .iter()
        .map(|p| serde_json::from_str(p).unwrap())
        .collect();
    assert_eq!(
        ended,
        [json!({
            "from": "running", "to": "ended", "paused_until": null,
            "unseen_since": started,
        })]
    );
    // Last seen stays when it was, and the next sweep has nothing to do.
    let agent = t.ok("GET", &format!("/v1/agents/{gone}"), None, None).await;
    assert_eq!(agent["last_seen"], json!(started), "{agent}");
    assert_eq!(t.end_unseen(), 0);

    // Its next call marks it running again.
    t.task(gone, "factory", "Back at work").await;
    assert_eq!(t.state_of(gone), "running");
}

#[tokio::test]
async fn the_sweep_keeps_a_session_that_waits_for_a_reset_works_through_a_delegate_or_coordinates()
{
    let t = T::new();
    t.board("factory", &[REPO]).await;
    let (limited, parent, coordinator) = ("t3:limited", "t3:parent", "t3:coord");
    let child = "t3:child";
    for agent in [limited, parent, coordinator] {
        t.register(agent, Some(REPO), Some("main")).await;
    }
    let delegated = json!({
        "id": child, "runtime": "claude", "device": "mac", "repo": REPO, "branch": "main",
        "native_ids": { "t3_thread": "child", "t3_parent": "parent" },
    });
    t.ok("POST", "/v1/agents", Some(child), Some(delegated.clone()))
        .await;
    // Waiting for a usage-limit reset two hours ahead.
    let reset = t.state.now() + TimeDelta::hours(2);
    t.ok(
        "POST",
        &format!("/v1/agents/{limited}/state"),
        Some(limited),
        Some(json!({ "state": "paused", "paused_until": reset })),
    )
    .await;
    let lease_until = (t.state.now() + TimeDelta::days(1)).timestamp_millis();
    t.exec(&format!(
        "UPDATE boards SET coordinator = '{coordinator}', coordinator_device = 'mac', \
         coordinator_expires_at = {lease_until} WHERE slug = 'factory'"
    ));

    // An hour later the child still works; the parent and the coordinator are unseen.
    t.advance(TimeDelta::minutes(61));
    t.ok("POST", "/v1/agents", Some(child), Some(delegated))
        .await;
    assert_eq!(t.end_unseen(), 0);
    assert_eq!(
        [limited, parent, coordinator].map(|a| t.state_of(a)),
        ["paused", "running", "running"]
    );
    // A running session that keeps a reset ahead waits for it too.
    t.exec(&format!(
        "UPDATE agents SET state = 'running' WHERE id = '{limited}'"
    ));
    assert_eq!(t.end_unseen(), 0);
    assert_eq!(t.state_of(limited), "running");

    // The child has stopped too, and the reset has passed: only the coordinator stays.
    t.advance(TimeDelta::minutes(61));
    assert_eq!(t.end_unseen(), 3);
    assert_eq!(
        [limited, parent, child, coordinator].map(|a| t.state_of(a)),
        ["ended", "ended", "ended", "running"]
    );

    // Once its lease lapses, the coordinator's session ends as well.
    t.exec("UPDATE boards SET coordinator_expires_at = 0 WHERE slug = 'factory'");
    assert_eq!(t.end_unseen(), 1);
    assert_eq!(t.state_of(coordinator), "ended");
}

#[tokio::test]
async fn live_and_live_sql_treat_ended_future_paused_until_as_live_with_parity() {
    use crate::db::live_sql;
    use crate::store::{is_live, live};

    let t = T::new();
    t.board("factory", &[REPO]).await;
    t.advance(TimeDelta::days(10));

    // Exhaustive unit + Rust-vs-SQL parity matrix across states, last_seen, and paused_until.
    t.state
        .db()
        .write(|| t.state.now(), t.state.settings(), |cx| {
            let now = cx.now_ms();
            let cutoff = cx.stale_cutoff();
            let sql = format!("SELECT CASE WHEN {} THEN 1 ELSE 0 END", live_sql(":id"));
            let mut idx = 0usize;
            for state in ["running", "idle", "paused", "ended"] {
                for (seen_label, last_seen) in [
                    ("stale", cutoff - 1),
                    ("at_cutoff", cutoff),
                    ("fresh", cutoff + 1),
                ] {
                    for (pause_label, paused_until) in [
                        ("none", None),
                        ("past", Some(now - 1)),
                        ("at_now", Some(now)),
                        ("future", Some(now + 60_000)),
                    ] {
                        idx += 1;
                        let id = format!("t3:parity-{idx}");
                        cx.db.execute(
                            "INSERT INTO agents (id, handle, runtime, device, role, state, paused_until, last_seen, created_at) \
                             VALUES (?1, ?1, 'claude', 'mac', 'worker', ?2, ?3, ?4, ?4)",
                            rusqlite::params![id, state, paused_until, last_seen],
                        )?;
                        let rust_direct = live(cx, last_seen, state, paused_until);
                        let rust_seen = is_live(cx, &id)?;
                        let sql_live: i64 = cx.db.query_row(
                            &sql,
                            rusqlite::named_params! {
                                ":id": id,
                                ":now": now,
                                ":cutoff": cutoff,
                            },
                            |r| r.get(0),
                        )?;
                        let expected = last_seen > cutoff
                            || (matches!(state, "paused" | "ended")
                                && paused_until.is_some_and(|p| p > now));
                        assert_eq!(
                            rust_direct, expected,
                            "store::live mismatch for state={state} seen={seen_label} pause={pause_label}"
                        );
                        assert_eq!(
                            rust_seen, rust_direct,
                            "store::is_live mismatch for state={state} seen={seen_label} pause={pause_label}"
                        );
                        assert_eq!(
                            sql_live == 1,
                            rust_direct,
                            "live_sql vs store::live parity mismatch for state={state} seen={seen_label} pause={pause_label}"
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();

    // End-to-end flow matching ops/agents.rs set_state/list: quota-paused agent closes
    // (state = 'ended', preserving future paused_until) and stays live past the 24h stale cutoff.
    let a = "t3:weekly-quota";
    t.register(a, Some(REPO), None).await;
    let task = t.task(a, "factory", "Owned while quota-paused").await;
    // Assign ownership on an open task so both `owner_stale` (Rust) and `ready` (Rust + SQL)
    // depend directly on owner liveness.
    t.exec(&format!(
        "UPDATE tasks SET owner = '{a}' WHERE id = '{task}'"
    ));
    let reset = t.state.now() + TimeDelta::days(5);
    let state_path = format!("/v1/agents/{a}/state");
    t.ok(
        "POST",
        &state_path,
        Some(a),
        Some(json!({ "state": "paused", "paused_until": reset.to_rfc3339() })),
    )
    .await;
    t.advance(TimeDelta::minutes(30));
    let ended = t
        .ok(
            "POST",
            &state_path,
            Some(a),
            Some(json!({ "state": "ended" })),
        )
        .await;
    assert_eq!(ended["state"], "ended");
    assert!(!ended["paused_until"].is_null());

    // Advance 30 hours: past 24h stale_cutoff, still well before the 5-day weekly reset.
    t.advance(TimeDelta::hours(30));
    let got = t.get_task(&task).await;
    assert_eq!(
        got["owner_stale"], false,
        "ended+future paused_until must stay live: {got}"
    );
    assert_eq!(
        got["ready"], false,
        "open task owned by live ended+paused_until agent must not be ready: {got}"
    );
    let ready_list = t
        .ok("GET", "/v1/tasks?board=factory&ready=true", None, None)
        .await;
    assert!(
        ready_list.as_array().unwrap().is_empty(),
        "SQL ready filter must agree that ended+future paused_until owner is live: {ready_list}"
    );
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["counts"]["ready"], 0, "{board}");

    // Once the reset passes, both Rust and SQL treat the ended agent as stale/not-live.
    t.advance(TimeDelta::days(5));
    let got_after = t.get_task(&task).await;
    assert_eq!(got_after["owner_stale"], true, "{got_after}");
    assert_eq!(got_after["ready"], true, "{got_after}");
    let ready_after = t
        .ok("GET", "/v1/tasks?board=factory&ready=true", None, None)
        .await;
    assert_eq!(ready_after.as_array().unwrap().len(), 1, "{ready_after}");
    assert_eq!(ready_after[0]["id"], task.as_str());
    let board_after = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board_after["counts"]["ready"], 1, "{board_after}");
}

#[tokio::test]
async fn stop_record_adds_note_to_each_doing_task_with_time_cause_link_and_closing_step() {
    let t = T::with(|c| c.defaults.max_doing_per_agent = 2);
    t.board("factory", &[REPO]).await;
    let a = "t3:paused-worker";
    let link = "https://app.t3.codes/threads/env1/paused-worker";
    t.ok(
        "POST",
        "/v1/agents",
        Some(a),
        Some(json!({
            "id": a,
            "runtime": "antigravity",
            "device": "mac",
            "repo": REPO,
            "native_ids": {
                "t3_thread": "paused-worker",
                "t3_link": link,
            },
        })),
    )
    .await;

    let review_task = t.task(a, "factory", "Review task").await;
    assert!(t.claim(a, &review_task).await.0.is_success());
    let review_ver = t.get_task(&review_task).await["version"].as_i64().unwrap();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{review_task}"),
        Some(a),
        Some(json!({ "agent": a, "status": "review", "version": review_ver })),
    )
    .await;

    let doing_1 = t.task(a, "factory", "First doing task").await;
    assert!(t.claim(a, &doing_1).await.0.is_success());
    let doing_2 = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(a),
            Some(json!({
                "board": "factory",
                "agent": a,
                "title": "Second doing task (child)",
                "body": "child work",
                "acceptance": "pass",
                "parent": doing_1,
                "claim": true,
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let stop_time = t.state.now();
    let state_path = format!("/v1/agents/{a}/state");
    // Validation: empty cause and non-https thread_link are rejected with 400 invalid.
    let (s, err) = t
        .call(
            "POST",
            &state_path,
            Some(a),
            Some(json!({
                "state": "idle",
                "stop": { "cause": "   ", "closing_step_ran": true }
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 400, "{err}");
    assert_eq!(err["code"], "invalid");
    let (s, err) = t
        .call(
            "POST",
            &state_path,
            Some(a),
            Some(json!({
                "state": "idle",
                "stop": {
                    "cause": "factory paused",
                    "closing_step_ran": false,
                    "thread_link": "http://not-https"
                }
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 400, "{err}");
    assert_eq!(err["code"], "invalid");

    // Pause halt with closing step: server adds stop note to BOTH doing tasks (not review),
    // using the registered `t3_link`, stop time, cause, and closing_step_ran=true.
    t.ok(
        "POST",
        &state_path,
        Some(a),
        Some(json!({
            "state": "idle",
            "stop": {
                "cause": "factory paused",
                "closing_step_ran": true,
                "at": stop_time.to_rfc3339(),
                "boards": ["factory"]
            }
        })),
    )
    .await;

    for tid in [&doing_1, &doing_2] {
        let detail = t.ok("GET", &format!("/v1/tasks/{tid}"), None, None).await;
        let notes = detail["notes"].as_array().unwrap();
        assert_eq!(notes.len(), 1, "{tid}: {notes:?}");
        let text = notes[0]["text"].as_str().unwrap();
        assert!(text.contains(&stop_time.to_rfc3339()), "{text}");
        assert!(text.contains("factory paused"), "{text}");
        assert!(text.contains(link), "{text}");
        assert!(text.contains("closing step ran: yes"), "{text}");
    }
    let review_detail = t
        .ok("GET", &format!("/v1/tasks/{review_task}"), None, None)
        .await;
    assert!(
        review_detail["notes"].as_array().unwrap().is_empty(),
        "non-doing task must not receive stop note: {review_detail}"
    );

    // Daemon interrupt without closing step (`closing_step_ran: false`), even when agent is
    // already idle, still emits `agent_state_changed` with stop metadata and writes the note.
    t.advance(TimeDelta::minutes(2));
    let interrupt_time = t.state.now();
    t.ok(
        "POST",
        &state_path,
        Some(a),
        Some(json!({
            "state": "idle",
            "stop": {
                "cause": "board factory paused on mac",
                "closing_step_ran": false,
                "at": interrupt_time.to_rfc3339(),
                "boards": ["factory"]
            }
        })),
    )
    .await;
    let detail = t
        .ok("GET", &format!("/v1/tasks/{doing_1}"), None, None)
        .await;
    let notes = detail["notes"].as_array().unwrap();
    assert_eq!(notes.len(), 2, "{notes:?}");
    let text = notes[1]["text"].as_str().unwrap();
    assert!(text.contains(&interrupt_time.to_rfc3339()), "{text}");
    assert!(text.contains("board factory paused on mac"), "{text}");
    assert!(text.contains(link), "{text}");
    assert!(text.contains("closing step ran: no"), "{text}");

    let events = t.ok("GET", "/v1/events", None, None).await;
    let stop_events: Vec<&serde_json::Value> = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "agent_state_changed" && !e["payload"]["stop"].is_null())
        .collect();
    assert_eq!(stop_events.len(), 2, "{stop_events:?}");
    assert_eq!(stop_events[0]["payload"]["stop"]["closing_step_ran"], true);
    assert_eq!(stop_events[0]["payload"]["stop"]["device"], "mac");
    assert_eq!(
        stop_events[0]["payload"]["stop"]["boards"],
        json!(["factory"])
    );
    assert_eq!(stop_events[1]["payload"]["stop"]["closing_step_ran"], false);

    // Recording a stop with `state: "ended"` (e.g. a cancelled ACP managed run) must
    // write the stop note WITHOUT reviving the agent back to `running`.
    t.advance(TimeDelta::minutes(2));
    let ended_time = t.state.now();
    let ended = t
        .ok(
            "POST",
            &state_path,
            Some(a),
            Some(json!({
                "state": "ended",
                "stop": {
                    "cause": "board factory paused on mac",
                    "closing_step_ran": false,
                    "at": ended_time.to_rfc3339(),
                    "boards": ["factory"]
                }
            })),
        )
        .await;
    assert_eq!(
        ended["state"], "ended",
        "stop note must not revive ended agent: {ended}"
    );
    let detail = t
        .ok("GET", &format!("/v1/tasks/{doing_1}"), None, None)
        .await;
    assert_eq!(detail["notes"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn end_unseen_ends_abandoned_idle_antigravity_sessions_with_guards_and_revival() {
    let t = T::new();
    t.board("factory", &[REPO]).await;

    let agy_standalone = "antigravity:abandoned-standalone";
    let agy_t3 = "t3:abandoned-agy-t3";
    let claude_idle = "t3:claude-idle";
    let agy_paused = "antigravity:paused-reset";
    let agy_parent = "t3:agy-parent";
    let agy_child = "t3:agy-child";
    let agy_coord = "t3:agy-coord";
    let agy_judge = "antigravity:agy-judge";

    for id in [
        agy_standalone,
        agy_t3,
        agy_paused,
        agy_parent,
        agy_coord,
        agy_judge,
    ] {
        t.register_as(id, "antigravity", Some(REPO), Some("main"))
            .await;
    }
    t.register(claude_idle, Some(REPO), Some("main")).await;
    let delegated_child = json!({
        "id": agy_child,
        "runtime": "antigravity",
        "device": "mac",
        "repo": REPO,
        "branch": "main",
        "native_ids": { "t3_thread": "agy-child", "t3_parent": "agy-parent" },
    });
    t.ok(
        "POST",
        "/v1/agents",
        Some(agy_child),
        Some(delegated_child.clone()),
    )
    .await;

    // Lease on standalone Antigravity session to verify lease release on idle -> ended.
    t.ok(
        "POST",
        "/v1/leases",
        Some(agy_standalone),
        Some(json!({ "agent": agy_standalone, "repo": REPO, "globs": ["src/agy.rs"] })),
    )
    .await;
    // Live managed review run on agy_judge; renewed at 61m so its 24h lease is still active at 24h1m.
    let task_id = t.task(claude_idle, "factory", "Review target").await;
    let judge_run_id = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_id,
                "board": "factory",
                "kind": "review",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "agent_id": agy_judge,
                "state": "running",
                "lease_expires_at": super::iso(t.state.now() + TimeDelta::hours(24)),
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Mark sessions idle (Stop hook fired; Antigravity has no SessionEnd).
    for id in [
        agy_standalone,
        agy_t3,
        claude_idle,
        agy_parent,
        agy_coord,
        agy_judge,
    ] {
        t.ok(
            "POST",
            &format!("/v1/agents/{}/state", id.replace(':', "%3A")),
            Some(id),
            Some(json!({ "state": "idle" })),
        )
        .await;
    }
    let reset = t.state.now() + TimeDelta::hours(30);
    t.ok(
        "POST",
        &format!("/v1/agents/{}/state", agy_paused.replace(':', "%3A")),
        Some(agy_paused),
        Some(json!({ "state": "paused", "paused_until": reset })),
    )
    .await;
    // Also test an idle row that retains a future paused_until.
    t.exec(&format!(
        "UPDATE agents SET state = 'idle' WHERE id = '{agy_paused}'"
    ));
    // Live coordinator lease on agy_coord (set after `set_state(idle)`, which refreshes the
    // lease to the default 45m TTL).
    let coord_until = (t.state.now() + TimeDelta::hours(30)).timestamp_millis();
    t.exec(&format!(
        "UPDATE boards SET coordinator = '{agy_coord}', coordinator_device = 'mac', \
         coordinator_expires_at = {coord_until} WHERE slug = 'factory'"
    ));
    let idle_since = t.state.now();

    // Past owner_left_secs (61m): idle Antigravity sessions waiting on user/CI stay idle!
    t.advance(TimeDelta::minutes(61));
    // Renew managed review run lease (without touching agy_judge's last_seen) so it outlives 24h1m.
    t.ok(
        "PATCH",
        &format!("/v1/runs/{judge_run_id}"),
        None,
        Some(json!({ "lease_expires_at": super::iso(t.state.now() + TimeDelta::hours(24)) })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/agents",
        Some(agy_child),
        Some(delegated_child.clone()),
    )
    .await;
    assert_eq!(t.end_unseen(), 0);
    for id in [
        agy_standalone,
        agy_t3,
        claude_idle,
        agy_paused,
        agy_parent,
        agy_coord,
        agy_judge,
    ] {
        assert_eq!(t.state_of(id), "idle", "{id} must stay idle at 61m");
    }

    // Past owner_stale_after_secs (24h total): abandoned idle Antigravity sessions end,
    // while claude_idle and all guarded Antigravity sessions stay idle.
    t.advance(TimeDelta::hours(23));
    t.ok("POST", "/v1/agents", Some(agy_child), Some(delegated_child))
        .await;
    let ended_count = t.end_unseen();
    assert_eq!(t.state_of(agy_standalone), "ended");
    assert_eq!(t.state_of(agy_t3), "ended");
    assert_eq!(t.state_of(claude_idle), "idle");
    assert_eq!(t.state_of(agy_paused), "idle");
    assert_eq!(t.state_of(agy_parent), "idle");
    assert_eq!(t.state_of(agy_coord), "idle");
    assert_eq!(t.state_of(agy_judge), "idle");
    assert_eq!(ended_count, 2);

    // Leases released, interactive run closed, last_seen preserved, and event records `from: "idle"`.
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM leases WHERE agent = '{agy_standalone}'"
        )),
        0
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM runs WHERE agent_id = '{agy_standalone}' \
             AND origin = 'interactive' AND state NOT IN ('succeeded', 'failed', 'cancelled', 'orphaned')"
        )),
        0
    );
    let standalone_agent = t
        .ok(
            "GET",
            &format!("/v1/agents/{}", agy_standalone.replace(':', "%3A")),
            None,
            None,
        )
        .await;
    assert_eq!(standalone_agent["last_seen"], json!(idle_since));
    let ended_events: Vec<serde_json::Value> = t
        .strings(&format!(
            "SELECT payload FROM events WHERE type = 'agent_state_changed' \
             AND actor = '{agy_standalone}' ORDER BY seq"
        ))
        .iter()
        .map(|p| serde_json::from_str(p).unwrap())
        .collect();
    assert_eq!(
        ended_events.last().unwrap(),
        &json!({
            "from": "idle",
            "to": "ended",
            "paused_until": null,
            "unseen_since": idle_since,
        })
    );

    // GET /v1/agents?board=factory&state=idle vs state=ended (backing `board status`).
    let idle_list = t
        .ok("GET", "/v1/agents?board=factory&state=idle", None, None)
        .await;
    let idle_ids: Vec<&str> = idle_list
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|a| a["id"].as_str())
        .collect();
    assert!(!idle_ids.contains(&agy_standalone), "{idle_ids:?}");
    assert!(!idle_ids.contains(&agy_t3), "{idle_ids:?}");
    assert!(idle_ids.contains(&claude_idle), "{idle_ids:?}");

    let ended_list = t
        .ok("GET", "/v1/agents?board=factory&state=ended", None, None)
        .await;
    let ended_ids: Vec<&str> = ended_list
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|a| a["id"].as_str())
        .collect();
    assert!(ended_ids.contains(&agy_standalone), "{ended_ids:?}");
    assert!(ended_ids.contains(&agy_t3), "{ended_ids:?}");

    // Resumed sessions revive to `running` on their next call (touch_agent or re-register).
    t.task(agy_standalone, "factory", "Resumed standalone")
        .await;
    assert_eq!(t.state_of(agy_standalone), "running");
    t.register_as(agy_t3, "antigravity", Some(REPO), Some("main"))
        .await;
    assert_eq!(t.state_of(agy_t3), "running");

    // Once guards clear (child unseen past owner_left_secs, reset passed, coordinator lease
    // lapsed, managed review run finished), the guarded idle Antigravity sessions end too.
    t.ok(
        "PATCH",
        &format!("/v1/runs/{judge_run_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;
    t.advance(TimeDelta::hours(7));
    // Re-keep revived sessions fresh so we assert strictly on the previously guarded ones.
    t.register_as(agy_standalone, "antigravity", Some(REPO), Some("main"))
        .await;
    t.register_as(agy_t3, "antigravity", Some(REPO), Some("main"))
        .await;
    // agy_child (running unseen 7h), agy_paused (reset passed), agy_parent (child no longer at
    // work), agy_coord (lease expired at 30h), agy_judge (managed run succeeded) all end.
    assert_eq!(t.end_unseen(), 5);
    for id in [agy_child, agy_paused, agy_parent, agy_coord, agy_judge] {
        assert_eq!(t.state_of(id), "ended", "{id} should end once guard clears");
    }
    assert_eq!(t.state_of(claude_idle), "idle");
}

#[tokio::test]
async fn register_validates_parent_agent_wakeable_and_session_links() {
    let t = T::new();

    // Self-parent is rejected with 400 invalid and an actionable next hint.
    let (status, code, body) = t
        .fail(
            "POST",
            "/v1/agents",
            Some("herder:self"),
            Some(json!({
                "id": "herder:self",
                "runtime": "herder",
                "device": "mac",
                "parent_agent": "herder:self",
            })),
        )
        .await;
    assert_eq!((status, code.as_str()), (400, "invalid"));
    assert!(!body["next"].as_str().unwrap_or("").is_empty());

    // Non-https session_link and thread_link are rejected with 400 invalid.
    for key in ["session_link", "thread_link"] {
        let (status, code, body) = t
            .fail(
                "POST",
                "/v1/agents",
                Some("herder:badlink"),
                Some(json!({
                    "id": "herder:badlink",
                    "runtime": "herder",
                    "device": "mac",
                    "native_ids": { key: "http://insecure.example/s/1" },
                })),
            )
            .await;
        assert_eq!((status, code.as_str()), (400, "invalid"), "{key}: {body}");
    }

    // Defaults: T3 defaults to wakeable=true; non-T3 defaults to wakeable=false.
    let t3 = t.register("t3:default-wake", None, None).await;
    assert_eq!(t3["wakeable"], json!(true));
    let pi = t
        .ok(
            "POST",
            "/v1/agents",
            Some("pi:default-nowake"),
            Some(json!({
                "id": "pi:default-nowake",
                "runtime": "pi",
                "device": "mac",
            })),
        )
        .await;
    assert_eq!(pi["wakeable"], json!(false));

    // Explicit wakeable=true on non-T3 harness and valid session_link persist across refreshes.
    let herder = t
        .ok(
            "POST",
            "/v1/agents",
            Some("herder:wake-1"),
            Some(json!({
                "id": "herder:wake-1",
                "runtime": "herder",
                "device": "mac",
                "wakeable": true,
                "native_ids": { "session_link": "https://herder.example/sessions/wake-1" },
            })),
        )
        .await;
    assert_eq!(herder["wakeable"], json!(true));
    assert_eq!(
        herder["native_ids"]["session_link"],
        "https://herder.example/sessions/wake-1"
    );

    // Re-registration omitting wakeable preserves true; explicit false flips it to false.
    let kept = t
        .ok(
            "POST",
            "/v1/agents",
            Some("herder:wake-1"),
            Some(json!({
                "id": "herder:wake-1",
                "runtime": "herder",
                "device": "mac",
            })),
        )
        .await;
    assert_eq!(kept["wakeable"], json!(true));
    let cleared = t
        .ok(
            "POST",
            "/v1/agents",
            Some("herder:wake-1"),
            Some(json!({
                "id": "herder:wake-1",
                "runtime": "herder",
                "device": "mac",
                "wakeable": false,
            })),
        )
        .await;
    assert_eq!(cleared["wakeable"], json!(false));

    // Legacy `native_ids["t3_parent"]` automatically populates `parent_agent`.
    let legacy_child = t
        .ok(
            "POST",
            "/v1/agents",
            Some("t3:legacy-child"),
            Some(json!({
                "id": "t3:legacy-child",
                "runtime": "claude",
                "device": "mac",
                "native_ids": { "t3_parent": "default-wake" },
            })),
        )
        .await;
    assert_eq!(legacy_child["parent_agent"], "t3:default-wake");
}

#[test]
fn migration_0059_backfills_parent_agent_wakeable_and_telegram_harness_holds() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("pre-0059.db");

    // Build a database at migration 58 (immediately before 0059).
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        crate::db::configure(&conn, crate::db::DEFAULT_WRITER_CACHE_KIB).unwrap();
        for (idx, sql) in crate::db::MIGRATIONS[..58].iter().enumerate() {
            conn.execute_batch(sql).unwrap();
            conn.pragma_update(None, "user_version", (idx + 1) as i64)
                .unwrap();
        }
        conn.execute(
            "INSERT INTO devices (name, token_hash, user, created_at) VALUES ('mac', 'hash', 0, 1000)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO agents (id, handle, runtime, device, role, native_ids, state, last_seen, created_at) \
             VALUES ('t3:parent-old', 't3:aaaa', 'claude', 'mac', 'worker', '{}', 'running', 1000, 1000)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO agents (id, handle, runtime, device, role, native_ids, state, last_seen, created_at) \
             VALUES ('t3:child-old', 't3:bbbb', 'claude', 'mac', 'worker', '{\"t3_parent\":\"parent-old\"}', 'running', 1000, 1000)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO agents (id, handle, runtime, device, role, native_ids, state, last_seen, created_at) \
             VALUES ('claude:standalone', 'claude:cccc', 'claude', 'mac', 'worker', '{}', 'running', 1000, 1000)",
            [],
        )
        .unwrap();
        // Valid 256-char boundary with every allowed native-id character (`A-Za-z0-9._:%-`).
        let max_valid_parent = format!("A-z_0.9:%-{}", "a".repeat(246));
        assert_eq!(max_valid_parent.len(), 256);
        let overlong_parent = "a".repeat(257);
        for (id, handle, native_ids) in [
            (
                "t3:child-max-valid",
                "t3:ddd1",
                serde_json::json!({ "t3_parent": max_valid_parent }).to_string(),
            ),
            (
                "t3:child-overlong",
                "t3:ddd2",
                serde_json::json!({ "t3_parent": overlong_parent }).to_string(),
            ),
            (
                "t3:child-bad-space",
                "t3:ddd3",
                serde_json::json!({ "t3_parent": "bad parent" }).to_string(),
            ),
            (
                "t3:child-bad-slash",
                "t3:ddd4",
                serde_json::json!({ "t3_parent": "bad/parent" }).to_string(),
            ),
            (
                "t3:child-bad-unicode",
                "t3:ddd5",
                serde_json::json!({ "t3_parent": "parent-é" }).to_string(),
            ),
            (
                "t3:child-bad-glob",
                "t3:ddd6",
                serde_json::json!({ "t3_parent": "bad*parent?" }).to_string(),
            ),
            (
                "t3:child-bad-nul",
                "t3:ddd7",
                serde_json::json!({ "t3_parent": "good\0bad" }).to_string(),
            ),
            (
                "t3:child-self",
                "t3:ddd8",
                serde_json::json!({ "t3_parent": "child-self" }).to_string(),
            ),
        ] {
            conn.execute(
                "INSERT INTO agents (id, handle, runtime, device, role, native_ids, state, last_seen, created_at) \
                 VALUES (?1, ?2, 'claude', 'mac', 'worker', ?3, 'running', 1000, 1000)",
                rusqlite::params![id, handle, native_ids],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO telegram_t3_holds (device, project, error, since, last_seen, sent_at) \
             VALUES ('mac', '/work/app', 'not running', 500, 900, 800)",
            [],
        )
        .unwrap();
    }

    // Reopen through Db::open so migration 0059 runs and backfills every table.
    let db = crate::Db::open(&db_path).unwrap();
    let settings = crate::config::Settings::default();
    db.read(super::start(), &settings, |cx| {
        // Loading all agents must succeed without FromSqlConversionFailure on malformed t3_parent.
        let all = crate::store::load_agents(cx, "1 = 1", &Vec::new())?;
        assert_eq!(all.len(), 11);

        let child = crate::store::get_agent(cx, &"t3:child-old".parse().unwrap())?;
        assert_eq!(
            child.parent_agent.as_ref().map(|a| a.as_str()),
            Some("t3:parent-old")
        );
        assert_eq!(child.wakeable, Some(true));

        let max_valid = crate::store::get_agent(cx, &"t3:child-max-valid".parse().unwrap())?;
        assert_eq!(
            max_valid.parent_agent.as_ref().map(|a| a.as_str()),
            Some(format!("t3:A-z_0.9:%-{}", "a".repeat(246)).as_str())
        );

        for rejected in [
            "t3:child-overlong",
            "t3:child-bad-space",
            "t3:child-bad-slash",
            "t3:child-bad-unicode",
            "t3:child-bad-glob",
            "t3:child-bad-nul",
            "t3:child-self",
        ] {
            let agent = crate::store::get_agent(cx, &rejected.parse().unwrap())?;
            assert_eq!(
                agent.parent_agent, None,
                "{rejected} must leave parent_agent NULL"
            );
        }

        let standalone = crate::store::get_agent(cx, &"claude:standalone".parse().unwrap())?;
        assert_eq!(standalone.parent_agent, None);
        assert_eq!(standalone.wakeable, Some(false));

        let hold: (String, String, String, String, i64, i64, Option<i64>) = cx.db.query_row(
            "SELECT device, harness, project, error, since, last_seen, sent_at \
             FROM telegram_harness_holds",
            [],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            },
        )?;
        assert_eq!(
            hold,
            (
                "mac".into(),
                "t3".into(),
                "/work/app".into(),
                "not running".into(),
                500,
                900,
                Some(800)
            )
        );
        Ok(())
    })
    .unwrap();
}

#[tokio::test]
async fn list_agents_has_paused_until_filters_and_uses_partial_index() {
    let t = T::new();
    let ended_limited = "t3:ended-limited";
    let ended_plain = "t3:ended-plain";
    let paused_limited = "t3:paused-limited";
    let paused_plain = "t3:paused-plain";
    let running = "t3:running-active";

    for id in [
        ended_limited,
        ended_plain,
        paused_limited,
        paused_plain,
        running,
    ] {
        t.register(id, Some(REPO), None).await;
    }

    let reset = (t.state.now() + TimeDelta::hours(2)).to_rfc3339();
    // Pause then end `ended_limited` so board-server preserves `paused_until` on the ended row.
    t.ok(
        "POST",
        &format!("/v1/agents/{ended_limited}/state"),
        Some(ended_limited),
        Some(json!({ "state": "paused", "paused_until": reset })),
    )
    .await;
    let ended_row = t
        .ok(
            "POST",
            &format!("/v1/agents/{ended_limited}/state"),
            Some(ended_limited),
            Some(json!({ "state": "ended" })),
        )
        .await;
    assert_eq!(ended_row["state"], "ended");
    assert!(
        !ended_row["paused_until"].is_null(),
        "expected preserved paused_until: {ended_row}"
    );

    t.ok(
        "POST",
        &format!("/v1/agents/{ended_plain}/state"),
        Some(ended_plain),
        Some(json!({ "state": "ended" })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/agents/{paused_limited}/state"),
        Some(paused_limited),
        Some(json!({ "state": "paused", "paused_until": reset })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/agents/{paused_plain}/state"),
        Some(paused_plain),
        Some(json!({ "state": "paused" })),
    )
    .await;

    let listed = |path: &'static str| {
        let t = &t;
        async move {
            let agents = t.ok("GET", path, None, None).await;
            let mut ids = agents
                .as_array()
                .unwrap()
                .iter()
                .map(|a| a["id"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            ids.sort();
            ids
        }
    };

    assert_eq!(
        listed("/v1/agents?state=ended&has_paused_until=true").await,
        [ended_limited]
    );
    assert_eq!(
        listed("/v1/agents?state=ended&has_paused_until=false").await,
        [ended_plain]
    );
    assert_eq!(
        listed("/v1/agents?state=ended").await,
        [ended_limited, ended_plain]
    );
    assert_eq!(
        listed("/v1/agents?has_paused_until=true").await,
        [ended_limited, paused_limited]
    );
    assert_eq!(
        listed("/v1/agents?state=paused&has_paused_until=false").await,
        [paused_plain]
    );

    // Even after `paused_until` elapses, `state=ended&has_paused_until=true` still returns the
    // row so `board watch` can resume it across daemon restarts or clock skew.
    t.advance(TimeDelta::hours(3));
    assert_eq!(
        listed("/v1/agents?state=ended&has_paused_until=true").await,
        [ended_limited]
    );

    // Invalid boolean query values are rejected with 400 invalid.
    let (status, err) = t
        .call(
            "GET",
            "/v1/agents?state=ended&has_paused_until=notabool",
            None,
            None,
        )
        .await;
    assert_eq!(status.as_u16(), 400, "{err}");
    assert_eq!(err["code"], "invalid", "{err}");

    // Verify SQLite uses the partial index `agents_state_paused_until` (no full table scan).
    let plan: Vec<String> = t
        .state
        .read(|cx| {
            let mut stmt = cx.db.prepare(
                "EXPLAIN QUERY PLAN \
                 SELECT id FROM agents \
                 WHERE 1 = 1 AND state = 'ended' AND paused_until IS NOT NULL \
                 ORDER BY handle",
            )?;
            let rows = stmt
                .query_map([], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
        .unwrap();
    let plan_text = plan.join("\n");
    assert!(
        plan_text.contains("USING INDEX agents_state_paused_until"),
        "expected partial index scan, got:\n{plan_text}"
    );
    assert!(
        !plan_text.contains("SCAN agents"),
        "must not full-scan agents table, got:\n{plan_text}"
    );
}

#[tokio::test]
async fn script_runtime_is_accepted_and_isolated_from_llm_usage_buckets() {
    let t = T::new();
    let script = t
        .ok(
            "POST",
            "/v1/agents",
            Some("script:config-sync"),
            Some(json!({
                "id": "script:config-sync",
                "runtime": "script",
                "device": "mac",
            })),
        )
        .await;
    assert_eq!(script["runtime"], "script");

    let dispatch = t
        .ok(
            "POST",
            "/v1/agents",
            Some("dispatch:mac"),
            Some(json!({
                "id": "dispatch:mac",
                "runtime": "script",
                "device": "mac",
                "role": "coordinator",
            })),
        )
        .await;
    assert_eq!(dispatch["runtime"], "script");

    // Populate both anthropic/default and antigravity/default buckets and verify Runtime::Script
    // does not map to either provider.
    for provider in ["anthropic", "antigravity"] {
        t.ok(
            "PUT",
            &format!("/v1/usage/{provider}/default"),
            None,
            Some(json!({
                "five_hour": { "percent": 99.0, "resets_at": "2026-11-06T17:00:00Z" },
                "seven_day": { "percent": 95.0, "resets_at": "2026-11-12T00:00:00Z" },
                "read_at": "2026-11-06T12:00:00Z",
                "device": "mac",
            })),
        )
        .await;
    }

    let script_usage = t
        .state
        .read(|cx| crate::ops::usage::latest_for_runtime(cx, board_proto::Runtime::Script))
        .await
        .unwrap();
    assert!(
        script_usage.is_none(),
        "Runtime::Script must not read any LLM usage bucket: {script_usage:?}"
    );
    let claude_usage = t
        .state
        .read(|cx| crate::ops::usage::latest_for_runtime(cx, board_proto::Runtime::Claude))
        .await
        .unwrap();
    assert!(
        claude_usage.is_some(),
        "Runtime::Claude must continue reading anthropic/default"
    );
}
