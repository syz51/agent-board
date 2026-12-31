use board_proto::{EVIDENCE_ITEMS_MAX, TaskStatus};
use chrono::TimeDelta;
use serde_json::{Value, json};

use super::{REPO, T, check, defaults, stale_after};
use crate::ops::tasks::{status_str, transition_allowed};

const A: &str = "t3:alpha";
const B: &str = "t3:beta";

async fn setup() -> T {
    setup_with(|_| {}).await
}

async fn setup_with(configure: impl FnOnce(&mut crate::ServerConfig)) -> T {
    let t = T::with(configure);
    t.register(A, Some(REPO), Some("main")).await;
    t.register(B, Some(REPO), Some("main")).await;
    t.board("factory", &[REPO]).await;
    let max_doing = t.state.settings().max_doing_per_agent;
    if max_doing > 1 {
        t.set_parallel_tasks("factory", max_doing).await;
    }
    t
}

/// Puts a fresh task into `status`, owned by A where an owner applies.
async fn task_in(t: &T, status: TaskStatus) -> String {
    let id = t.task(A, "factory", "Exercise a transition").await;
    match status {
        TaskStatus::Open => {}
        TaskStatus::Doing => assert!(t.claim(A, &id).await.0.is_success()),
        TaskStatus::Blocked => {
            assert!(t.claim(A, &id).await.0.is_success());
            let (s, v) = t
                .patch(
                    A,
                    &id,
                    json!({ "status": "blocked", "blocked_reason": "waiting" }),
                )
                .await;
            assert!(s.is_success(), "{v}");
        }
        TaskStatus::Review => {
            assert!(t.claim(A, &id).await.0.is_success());
            assert!(
                t.patch(A, &id, json!({ "status": "review" }))
                    .await
                    .0
                    .is_success()
            );
        }
        TaskStatus::Done => {
            assert!(t.claim(A, &id).await.0.is_success());
            assert!(t.done(A, &id, check(0)).await.0.is_success());
        }
        TaskStatus::Dropped => {
            assert!(
                t.patch(A, &id, json!({ "status": "dropped" }))
                    .await
                    .0
                    .is_success()
            );
        }
    }
    assert_eq!(t.get_task(&id).await["status"], json!(status));
    id
}

#[tokio::test]
async fn every_status_change_follows_the_table() {
    let t = T::with(|c| c.defaults.max_doing_per_agent = 100);
    t.register(A, Some(REPO), Some("main")).await;
    t.board("factory", &[REPO]).await;
    t.set_parallel_tasks("factory", 100).await;
    use TaskStatus::*;
    let all = [Open, Doing, Blocked, Review, Done, Dropped];
    let expected_allowed = [
        (Open, Blocked),
        (Open, Review),
        (Open, Dropped),
        (Doing, Blocked),
        (Doing, Review),
        (Doing, Open),
        (Doing, Dropped),
        (Blocked, Open),
        (Blocked, Doing),
        (Blocked, Review),
        (Blocked, Dropped),
        (Review, Open),
        (Review, Doing),
        (Review, Blocked),
        (Review, Dropped),
        (Done, Open),
        (Dropped, Open),
    ];
    for from in all {
        for to in all {
            if from == to {
                continue;
            }
            let allowed = expected_allowed.contains(&(from, to));
            assert_eq!(transition_allowed(from, to), allowed, "{from:?} -> {to:?}");
            let id = task_in(&t, from).await;
            let mut body = json!({ "status": to });
            if to == Blocked {
                body["blocked_reason"] = json!("waiting on review");
            }
            let (status, value) = t.patch(A, &id, body).await;
            if allowed {
                assert!(status.is_success(), "{from:?} -> {to:?}: {value}");
                assert_eq!(value["status"], json!(to));
                if to == Open {
                    assert_eq!(
                        value["owner"],
                        Value::Null,
                        "{from:?} -> open clears the owner"
                    );
                } else if (from, to) == (Open, Review) {
                    assert_eq!(
                        value["owner"],
                        json!(A),
                        "open -> review claims ownership for the caller"
                    );
                }
            } else {
                assert_eq!(status.as_u16(), 400, "{from:?} -> {to:?}: {value}");
                assert_eq!(value["code"], "invalid_transition");
                let next = value["next"].as_str().unwrap();
                if (from, to) == (Open, Doing) {
                    assert!(next.contains("task_claim"), "{next}");
                }
                if to == Done {
                    assert!(
                        next.contains(&format!("task_done {id}"))
                            && next.contains(&format!("board done {id}"))
                            && next.contains("--check")
                            && next.contains("--exit")
                            && next.contains("--commit")
                            && next.contains("--pr")
                            && next.contains("--artifact"),
                        "{next}"
                    );
                } else if (from, to) != (Open, Doing) {
                    // The hint lists exactly the moves the table allows.
                    let targets: Vec<&str> = all
                        .iter()
                        .filter(|t| expected_allowed.contains(&(from, **t)))
                        .map(|t| status_str(*t))
                        .collect();
                    assert!(next.ends_with(&targets.join(", ")), "{next}");
                }
            }
        }
    }
}

#[tokio::test]
async fn owner_only_transitions() {
    // A holds several tasks at once here.
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 10).await;
    let id = task_in(&t, TaskStatus::Doing).await;
    let (code, kind, _) = t
        .fail(
            "PATCH",
            &format!("/v1/tasks/{id}"),
            Some(B),
            Some(json!({
                "agent": B, "version": t.get_task(&id).await["version"], "status": "open",
            })),
        )
        .await;
    assert_eq!((code, kind.as_str()), (403, "forbidden"));

    let blocked = task_in(&t, TaskStatus::Blocked).await;
    let (s, v) = t.patch(B, &blocked, json!({ "status": "doing" })).await;
    assert_eq!(s.as_u16(), 403, "{v}");

    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{id}/release"),
            Some(B),
            Some(json!({ "agent": B })),
        )
        .await;
    assert_eq!(s.as_u16(), 403, "{v}");
    let released = t
        .ok(
            "POST",
            &format!("/v1/tasks/{id}/release"),
            Some(A),
            Some(json!({ "agent": A })),
        )
        .await;
    assert_eq!(released["status"], "open");
    assert_eq!(released["owner"], Value::Null);
}

const C: &str = "t3:coord";
const U: &str = "claude:user-session";

/// PATCHes `task` to `status` as `agent`, through the user token when `user`.
async fn move_as(t: &T, agent: &str, user: bool, task: &str, status: &str) -> (u16, Value) {
    let version = t.get_task(task).await["version"].clone();
    let mut body = json!({ "agent": agent, "version": version, "status": status });
    if status == "blocked" {
        body["blocked_reason"] = json!("waiting");
    }
    let path = format!("/v1/tasks/{task}");
    let (s, v) = if user {
        let bearer = format!("Bearer {}", t.user_token);
        t.send(
            "PATCH",
            &path,
            &[("authorization", bearer.as_str()), ("x-board-agent", agent)],
            Some(body),
        )
        .await
    } else {
        t.call("PATCH", &path, Some(agent), Some(body)).await
    };
    (s.as_u16(), v)
}

#[tokio::test]
async fn only_the_owner_coordinator_or_user_change_an_owned_tasks_status() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 10).await;
    t.register(C, Some(REPO), None).await;
    t.register(U, None, None).await;

    // Another agent may not drop, block, review, resume or reopen A's task.
    for (from, to) in [
        (TaskStatus::Doing, "dropped"),
        (TaskStatus::Doing, "blocked"),
        (TaskStatus::Doing, "review"),
        (TaskStatus::Doing, "open"),
        (TaskStatus::Blocked, "open"),
        (TaskStatus::Blocked, "doing"),
        (TaskStatus::Blocked, "dropped"),
        (TaskStatus::Review, "open"),
        (TaskStatus::Review, "doing"),
        (TaskStatus::Review, "dropped"),
    ] {
        let id = task_in(&t, from).await;
        let (s, v) = move_as(&t, B, false, &id, to).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (403, Some("forbidden")),
            "{from:?} -> {to}: {v}"
        );
        assert!(v["message"].as_str().unwrap().contains(A), "{v}");
        assert_eq!(t.get_task(&id).await["owner"], A);
    }
    // Before the coordinator is named, C is just another agent.
    let review = task_in(&t, TaskStatus::Review).await;
    assert_eq!(move_as(&t, C, false, &review, "doing").await.0, 403);

    // Anyone may change an unowned or closed task.
    let open = task_in(&t, TaskStatus::Open).await;
    assert_eq!(move_as(&t, B, false, &open, "blocked").await.0, 200);
    let done = task_in(&t, TaskStatus::Done).await;
    let (s, v) = move_as(&t, B, false, &done, "open").await;
    assert_eq!((s, &v["owner"]), (200, &Value::Null), "{v}");

    // The board's coordinator may; moving to doing makes it the owner.
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/factory/coordinator",
        Some(C),
        Some(json!({ "device": "mac", "agent": C })),
    )
    .await;
    let (s, v) = move_as(&t, C, false, &review, "doing").await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(C)), "{v}");
    let detail = t
        .ok("GET", &format!("/v1/tasks/{review}"), None, None)
        .await;
    let moved = detail["history"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    assert_eq!(
        (
            &moved["payload"]["previous_owner"],
            &moved["payload"]["owner"]
        ),
        (&json!(A), &json!(C)),
        "{moved}"
    );
    assert!(
        moved["payload"]["fields"]
            .as_array()
            .unwrap()
            .contains(&json!("owner")),
        "{moved}"
    );
    // A hears that its task moved away.
    let alerts = t
        .ok(
            "GET",
            &format!("/v1/snapshot?agent={A}&kind=alerts"),
            Some(A),
            None,
        )
        .await;
    assert!(
        alerts["text"].as_str().unwrap().contains(&review),
        "{alerts}"
    );

    let doing = task_in(&t, TaskStatus::Doing).await;
    let (s, v) = move_as(&t, C, false, &doing, "dropped").await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(A)), "{v}");
    let blocked = task_in(&t, TaskStatus::Blocked).await;
    let released = t
        .ok(
            "POST",
            &format!("/v1/tasks/{blocked}/release"),
            Some(C),
            Some(json!({ "agent": C })),
        )
        .await;
    assert_eq!(released["owner"], Value::Null);

    // So may the user, acting through a user token.
    let blocked = task_in(&t, TaskStatus::Blocked).await;
    let (s, v) = move_as(&t, U, true, &blocked, "doing").await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(U)), "{v}");
    let doing = task_in(&t, TaskStatus::Doing).await;
    let (s, v) = move_as(&t, U, true, &doing, "review").await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(A)), "{v}");

    // A stale owner's task is taken first by a managed worker, which is logged. Nobody runs
    // the board now (autopilot off, the lease run out), and the owner has left, so a drop
    // with a reason needs no take.
    let doing = task_in(&t, TaskStatus::Doing).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": false })),
    )
    .await;
    t.advance(stale_after() + TimeDelta::hours(1));
    t.register(B, Some(REPO), None).await;
    start_managed_worker(&t, B).await;
    let (s, v) = move_as(&t, B, false, &doing, "review").await;
    assert_eq!(s, 403, "{v}");
    let next = v["next"].as_str().unwrap();
    assert!(next.starts_with("the owner is stale: take it first"), "{v}");
    assert!(next.contains("reason=<why>"), "{v}");
    let (s, v) = move_as(&t, B, false, &doing, "dropped").await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
}

#[tokio::test]
async fn take_refuses_an_open_task_while_a_blocker_is_open() {
    let t = setup().await;
    let blocker = t.task(A, "factory", "Blocker").await;
    let waiting = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Waiting", "blockers": [blocker] }),
        )
        .await;
    // An open task with a stale owner, as rows from before open cleared the owner.
    t.exec(&format!(
        "UPDATE tasks SET owner = '{A}' WHERE id = '{waiting}'"
    ));
    t.advance(stale_after() + TimeDelta::hours(1));
    t.register(B, Some(REPO), None).await;
    let take = |task: String| {
        let t = &t;
        async move {
            t.call(
                "POST",
                &format!("/v1/tasks/{task}/take"),
                Some(B),
                Some(json!({ "agent": B })),
            )
            .await
        }
    };
    let (s, v) = take(waiting.clone()).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&blocker), "{v}");
    assert_eq!(t.get_task(&waiting).await["status"], "open");

    t.exec(&format!(
        "UPDATE tasks SET status = 'done' WHERE id = '{blocker}'"
    ));
    let (s, v) = take(waiting.clone()).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(B))
    );
}

#[tokio::test]
async fn blocked_needs_a_reason_or_an_open_blocker() {
    let t = setup().await;
    let first = t.task(A, "factory", "First step").await;
    let second = t.task(A, "factory", "Second step").await;
    let (s, v) = t.patch(A, &second, json!({ "status": "blocked" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    let v = t
        .patch(
            A,
            &second,
            json!({ "status": "blocked", "blockers": [first] }),
        )
        .await
        .1;
    assert_eq!(v["status"], "blocked");
    assert_eq!(v["ready"], false);

    let (s, v) = t.patch(A, &first, json!({ "blocked_reason": "why" })).await;
    assert_eq!(s.as_u16(), 400, "reason without blocked: {v}");
    // The refusal names the way out: block the task, or leave the field out.
    assert_eq!(
        v["message"], "blocked_reason applies only to blocked tasks",
        "{v}"
    );
    assert_eq!(
        v["next"],
        format!("send status=blocked with the reason, or leave blocked_reason out ({first})"),
        "{v}"
    );
}

#[tokio::test]
async fn a_blank_blocked_reason_counts_as_absent() {
    let t = setup().await;
    // Resuming with a blank reason, as agents send it: the move out of blocked clears it.
    for blank in ["", "  "] {
        let id = task_in(&t, TaskStatus::Blocked).await;
        let (s, v) = t
            .patch(
                A,
                &id,
                json!({ "status": "doing", "blocked_reason": blank }),
            )
            .await;
        assert!(s.is_success(), "{v}");
        assert_eq!(
            (&v["status"], &v["blocked_reason"]),
            (&json!("doing"), &Value::Null),
            "{v}"
        );
        // Blank on a task in doing is ignored, not refused as a reason off blocked.
        let (s, v) = t.patch(A, &id, json!({ "blocked_reason": blank })).await;
        assert!(s.is_success(), "{v}");
        let (s, v) = t.done(A, &id, check(0)).await;
        assert!(s.is_success(), "{v}");
    }
    // A task that stays blocked keeps its reason: a blank one sent with other changes,
    // as a tool filling every field does, does not erase it.
    let id = task_in(&t, TaskStatus::Blocked).await;
    let other = t.task(A, "factory", "Other step").await;
    let (s, v) = t
        .patch(A, &id, json!({ "blockers": [other], "blocked_reason": "" }))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["blocked_reason"], "waiting", "{v}");
    // Blocked with a blank reason and nothing to wait on is still refused, for that.
    let id = task_in(&t, TaskStatus::Doing).await;
    let (s, v) = t
        .patch(A, &id, json!({ "status": "blocked", "blocked_reason": "" }))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("needs a reason"),
        "{v}"
    );
}

#[tokio::test]
async fn moving_to_doing_waits_on_blockers_and_not_before_as_a_claim_does() {
    let t = setup().await;
    let first = t.task(A, "factory", "First step").await;
    let second = t.task(A, "factory", "Second step").await;
    assert!(t.claim(A, &second).await.0.is_success());
    let (s, v) = t
        .patch(
            A,
            &second,
            json!({ "status": "blocked", "blockers": [first] }),
        )
        .await;
    assert!(s.is_success(), "{v}");

    // A blocker not done refuses the move.
    let (s, v) = t.patch(A, &second, json!({ "status": "doing" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains(&format!("{first} (open)")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains(&format!("task_update {second} status=doing blockers=")),
        "{v}"
    );
    assert_eq!(t.get_task(&second).await["status"], "blocked");

    // The same request may drop the blocker it no longer waits on.
    let (s, v) = t
        .patch(A, &second, json!({ "status": "doing", "blockers": [] }))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["status"], "doing", "{v}");

    // A not_before still ahead refuses it too, until it passes or the request clears it.
    let at = super::iso(super::start() + TimeDelta::days(1));
    let (s, v) = t
        .patch(
            A,
            &second,
            json!({ "status": "blocked", "blocked_reason": "later", "not_before": at }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.patch(A, &second, json!({ "status": "doing" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("waits until"),
        "{v}"
    );
    assert!(
        v["next"].as_str().unwrap().contains(&format!(
            "task_update {second} status=doing not_before=none"
        )),
        "{v}"
    );
    let (s, v) = t
        .patch(A, &second, json!({ "status": "doing", "not_before": null }))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["status"], "doing", "{v}");

    // Review to doing waits the same way, on a blocker and on a date; one refusal names
    // both, and so does its next step.
    let (s, v) = t
        .patch(
            A,
            &second,
            json!({ "status": "review", "blockers": [first], "not_before": at }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.patch(A, &second, json!({ "status": "doing" })).await;
    assert_eq!(s.as_u16(), 400, "{v}");
    let message = v["message"].as_str().unwrap();
    assert!(
        message.contains(&format!("{first} (open)")) && message.contains("until"),
        "{v}"
    );
    assert!(
        v["next"].as_str().unwrap().contains(&format!(
            "task_update {second} status=doing blockers=[the rest] not_before=none"
        )),
        "{v}"
    );

    // The wait is checked before the doing limit, as a claim does: an agent at its limit
    // is not told to park its task in doing for a move that would be refused anyway.
    let busy = t.task(A, "factory", "Busy").await;
    assert!(t.claim(A, &busy).await.0.is_success());
    let (s, v) = t.patch(A, &second, json!({ "status": "doing" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let (s, v) = t.patch(A, &busy, json!({ "status": "review" })).await;
    assert!(s.is_success(), "{v}");

    // Once the blocker is done and the date passed, the move goes through.
    assert!(t.claim(B, &first).await.0.is_success());
    assert!(t.done(B, &first, check(0)).await.0.is_success());
    t.advance(TimeDelta::days(1));
    let (s, v) = t.patch(A, &second, json!({ "status": "doing" })).await;
    assert!(s.is_success(), "{v}");
}

#[tokio::test]
async fn done_requires_evidence() {
    // A holds several tasks at once here.
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 10).await;
    let id = task_in(&t, TaskStatus::Doing).await;

    let (s, v) = t.done(A, &id, json!([])).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("evidence_required"))
    );
    let (s, v) = t
        .done(A, &id, json!([{ "kind": "check", "value": "cargo test" }]))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("evidence_required"))
    );
    assert!(v["next"].as_str().unwrap().contains("exit_code"));

    let (s, v) = t.done(B, &id, check(0)).await;
    assert_eq!(s.as_u16(), 403, "only the owner: {v}");

    let open = task_in(&t, TaskStatus::Open).await;
    let (s, v) = t.done(A, &open, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["status"].as_str(), v["owner"].as_str()),
        (200, Some("done"), Some(A)),
        "claimable unowned open task is claimed and closed: {v}"
    );

    for evidence in [
        json!([{ "kind": "commit", "value": "4e1c2ab" }]),
        json!([{ "kind": "pr", "value": "https://example.com/pr/1" }]),
        json!([{ "kind": "artifact", "value": "target/report.html" }]),
    ] {
        let id = task_in(&t, TaskStatus::Review).await;
        let (s, v) = t.done(A, &id, evidence).await;
        assert!(s.is_success(), "{v}");
        assert_eq!(v["status"], "done");
    }
    let (s, v) = t.done(A, &id, check(0)).await;
    assert!(s.is_success(), "{v}");
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    assert_eq!(detail["evidence"][0]["exit_code"], 0);
    assert_eq!(detail["evidence"][0]["agent"], A);
}

#[tokio::test]
async fn done_enforces_evidence_items_max() {
    let t = setup().await;
    let id = task_in(&t, TaskStatus::Doing).await;

    let mut over: Vec<Value> = (0..EVIDENCE_ITEMS_MAX)
        .map(|i| json!({ "kind": "commit", "value": format!("abc{i:04}") }))
        .collect();
    over.push(json!({ "kind": "artifact", "value": "target/report.html" }));

    let (s, v) = t.done(A, &id, Value::Array(over)).await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
    assert_eq!(
        v["message"].as_str(),
        Some(format!("at most {EVIDENCE_ITEMS_MAX} evidence items").as_str())
    );

    let at_cap: Vec<Value> = (0..EVIDENCE_ITEMS_MAX)
        .map(|i| match i % 4 {
            0 => json!({ "kind": "check", "value": format!("check {i}"), "exit_code": 0 }),
            1 => json!({ "kind": "commit", "value": format!("abc{i:04}") }),
            2 => json!({ "kind": "pr", "value": format!("https://example.com/pr/{i}") }),
            _ => json!({ "kind": "artifact", "value": format!("target/out-{i}.txt") }),
        })
        .collect();
    let (s, v) = t.done(A, &id, Value::Array(at_cap)).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["status"], "done");
}

#[tokio::test]
async fn claims_follow_ownership_blockers_and_the_doing_limit() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 1).await;
    let first = t.task(A, "factory", "First").await;
    let second = t.task(A, "factory", "Second").await;
    let waiting = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Waits", "blockers": [first] }),
        )
        .await;

    let (s, v) = t.claim(A, &first).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(A))
    );
    // Claiming again is idempotent for the owner.
    assert!(t.claim(A, &first).await.0.is_success());

    let (s, v) = t.claim(B, &first).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused"))
    );
    assert!(v["message"].as_str().unwrap().contains("owns"), "{v}");
    assert!(v["next"].as_str().unwrap().contains("ready"), "{v}");

    let (s, v) = t.claim(A, &second).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused"))
    );
    assert!(v["message"].as_str().unwrap().contains(&first), "{v}");
    // The refusal says which parked state fits which wait.
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains(&format!(
            "task_update {first} status=review, then task_note {first} naming the PR"
        )) && next.contains("status=blocked with blocked_reason")
            && next.contains(&format!(
                "only a date -> release {first} and set its not_before"
            )),
        "{v}"
    );

    let (s, v) = t.claim(B, &waiting).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition"))
    );
    assert!(v["message"].as_str().unwrap().contains(&first), "{v}");

    // In review, the first no longer counts against the limit.
    assert!(
        t.patch(A, &first, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    assert!(t.claim(A, &second).await.0.is_success());
    let stats = t.ok("GET", "/v1/stats?days=1", None, None).await;
    assert_eq!(stats["claims_refused"], 2);
}

#[tokio::test]
async fn a_task_done_in_its_blockers_pr_is_claimed_while_the_blocker_is_in_review() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 10).await;
    let review = |title: &'static str| {
        let t = &t;
        async move {
            let id = t.task(A, "factory", title).await;
            assert!(t.claim(A, &id).await.0.is_success());
            let (s, v) = t.patch(A, &id, json!({ "status": "review" })).await;
            assert!(s.is_success(), "{v}");
            id
        }
    };
    let waiting_on = |blocker: &str, parent: Option<&str>| {
        let t = &t;
        let mut body = json!({ "board": "factory", "title": "Folded in", "blockers": [blocker] });
        if let Some(parent) = parent {
            body["parent"] = json!(parent);
        }
        async move { t.task_with(A, body).await }
    };

    // A grandchild waiting on its grandparent in review, A's: another agent may claim it
    // and move it to review alongside, yet it is not ready, so no coordinator starts it.
    let parent = review("Parent").await;
    let child = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Child", "parent": parent }),
        )
        .await;
    let grandchild = waiting_on(&parent, Some(&child)).await;
    assert_eq!(t.get_task(&grandchild).await["ready"], false);
    let (s, v) = t.claim(B, &grandchild).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(B))
    );
    let (s, v) = t.patch(B, &grandchild, json!({ "status": "review" })).await;
    assert!(s.is_success(), "{v}");
    // Its claim resumes it from review too.
    let (s, v) = t.claim(B, &grandchild).await;
    assert_eq!(
        (s.is_success(), v["status"].as_str()),
        (true, Some("doing")),
        "{v}"
    );

    // A blocker in review that the claiming agent owns, with no parent link.
    let own = review("Own").await;
    let follows = waiting_on(&own, None).await;
    let (s, v) = t.claim(A, &follows).await;
    assert!(s.is_success(), "{v}");

    // The same blocker refuses another agent, naming it and the rule.
    let other = waiting_on(&own, None).await;
    let (s, v) = t.claim(B, &other).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&own), "{v}");
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains("a blocker in review that is an ancestor of the task or yours"),
        "{v}"
    );
    // So does an ancestor that is not in review yet.
    let busy = t.task(A, "factory", "Busy parent").await;
    assert!(t.claim(A, &busy).await.0.is_success());
    let early = waiting_on(&busy, Some(&busy)).await;
    let (s, v) = t.claim(B, &early).await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert!(v["message"].as_str().unwrap().contains(&busy), "{v}");
    // And a task created claimed checks the same way.
    let (s, v) = t
        .call(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(
                json!({ "agent": A, "board": "factory", "title": "Filed and folded",
                         "parent": parent, "blockers": [parent], "claim": true }),
            ),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["status"], "doing");

    // A move to doing checks the owner the request leaves: B's blocked task waiting on A's
    // blocker in review is refused for B, and allowed when handed to A in the same request.
    let handed = t.task(A, "factory", "Handed over").await;
    assert!(t.claim(B, &handed).await.0.is_success());
    let (s, v) = t
        .patch(
            B,
            &handed,
            json!({ "status": "blocked", "blockers": [own] }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.patch(B, &handed, json!({ "status": "doing" })).await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains("a blocker in review that is an ancestor of the task or yours"),
        "{v}"
    );
    let (s, v) = t
        .patch(B, &handed, json!({ "status": "doing", "owner": A }))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(A))
    );

    // A take of an open task with a stale owner follows the same rule.
    let taken = waiting_on(&parent, Some(&parent)).await;
    t.exec(&format!(
        "UPDATE tasks SET owner = '{A}' WHERE id = '{taken}'"
    ));
    t.advance(stale_after() + TimeDelta::hours(1));
    t.register(B, Some(REPO), None).await;
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{taken}/take"),
            Some(B),
            Some(json!({ "agent": B })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(B))
    );
}

#[tokio::test]
async fn claim_resumes_a_parked_task_that_is_the_callers_or_nobodys() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 10).await;

    // The owner's claim resumes its task in review, as task_update status=doing would.
    let reviewed = task_in(&t, TaskStatus::Review).await;
    let (s, v) = t.claim(B, &reviewed).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains(&format!("owns {reviewed}")),
        "{v}"
    );
    let before = t.get_task(&reviewed).await;
    let (s, v) = t.claim(A, &reviewed).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(A)),
        "{v}"
    );
    assert_eq!(v["doing_since"], before["doing_since"], "{v}");
    let events = events_of(&t, &reviewed).await;
    let event = events.last().unwrap();
    assert_eq!(
        event,
        &(
            "task_updated".to_owned(),
            json!({ "fields": ["status"], "from": "review", "to": "doing" })
        ),
        "{events:?}"
    );

    // A blocked task resumes once its blockers are done; until then the claim names them.
    let blocker = t.task(A, "factory", "Blocker").await;
    let waiting = t.task(A, "factory", "Waits").await;
    assert!(t.claim(A, &waiting).await.0.is_success());
    let (s, v) = t
        .patch(
            A,
            &waiting,
            json!({ "status": "blocked", "blockers": [blocker] }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &waiting).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&blocker), "{v}");
    // The owner is not sent away to other ready work.
    assert!(!v["next"].as_str().unwrap().contains("ready"), "{v}");
    assert!(t.claim(A, &blocker).await.0.is_success());
    let (s, v) = t.done(A, &blocker, check(0)).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &waiting).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["status"], "doing", "{v}");

    // A reason someone else set on the owner's task may name a wait on the user: the
    // owner's claim is refused, quoting it, and the task keeps the reason.
    let told = t.task(A, "factory", "Told to wait").await;
    assert!(t.claim(A, &told).await.0.is_success());
    let (s, v) = patch_as(
        &t,
        B,
        true,
        &told,
        json!({ "status": "blocked", "blocked_reason": "the user picks the host" }),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let (s, v) = t.claim(A, &told).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains("\"the user picks the host\"")
            && next.contains(&format!("task_update {told} status=doing"))
            && next.contains(&format!("task_done {told}"))
            && !next.contains("status=open"),
        "{v}"
    );
    let kept = t.get_task(&told).await;
    assert_eq!(
        (kept["status"].as_str(), kept["blocked_reason"].as_str()),
        (Some("blocked"), Some("the user picks the host")),
        "{kept}"
    );

    // The owner set this reason itself and judges when it no longer holds: its claim
    // clears the reason and resumes the task, as task_update status=doing does.
    let asked = t.task(A, "factory", "Waits on the user").await;
    assert!(t.claim(A, &asked).await.0.is_success());
    let (s, v) = t
        .patch(
            A,
            &asked,
            json!({ "status": "blocked", "blocked_reason": "waiting on ask #12" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    // While its ask is open, the task waits on the user: refused, naming the ask.
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": asked, "kind": "decision",
                "question": "Go ahead?", "options": ["yes", "no"],
            })),
        )
        .await;
    let (s, v) = t.claim(A, &asked).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains(&format!("waits on ask #{}", ask["id"])),
        "{v}"
    );
    assert_eq!(t.get_task(&asked).await["status"], "blocked", "{v}");
    // Once the ask is closed, the same claim resumes the task.
    t.ok(
        "POST",
        &format!("/v1/asks/{}/withdraw", ask["id"]),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let (s, v) = t.claim(A, &asked).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(A)),
        "{v}"
    );
    assert_eq!(v["blocked_reason"], Value::Null, "{v}");
    let events = events_of(&t, &asked).await;
    assert_eq!(
        events.last().unwrap(),
        &(
            "task_updated".to_owned(),
            json!({
                "fields": ["status", "blocked_reason"], "from": "blocked", "to": "doing"
            })
        ),
        "{events:?}"
    );

    // The owner's own reason does not skip the other checks: a blocker that is not done
    // still refuses the claim, and the reason stays.
    let gate = t.task(A, "factory", "Gate").await;
    let both = t.task(A, "factory", "Reason and blocker").await;
    assert!(t.claim(A, &both).await.0.is_success());
    let (s, v) = t
        .patch(
            A,
            &both,
            json!({ "status": "blocked", "blocked_reason": "needs the gate", "blockers": [gate] }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &both).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&gate), "{v}");
    let kept = t.get_task(&both).await;
    assert_eq!(
        (kept["status"].as_str(), kept["blocked_reason"].as_str()),
        (Some("blocked"), Some("needs the gate")),
        "{kept}"
    );

    // Nobody's task blocked with a reason: the hint names clearing it, then claiming.
    let held = t.task(A, "factory", "Held for the user").await;
    let (s, v) = t
        .patch(
            A,
            &held,
            json!({ "status": "blocked", "blocked_reason": "waiting on the user" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["owner"], Value::Null, "{v}");
    let (s, v) = t.claim(B, &held).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains(&format!(
            "task_update {held} status=open, then task_claim {held}"
        )) && !next.contains("task_done"),
        "{v}"
    );
    // The step it names works: open clears the reason, and the claim takes it.
    let (s, v) = t.patch(B, &held, json!({ "status": "open" })).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["blocked_reason"], Value::Null, "{v}");
    let (s, v) = t.claim(B, &held).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(B)),
        "{v}"
    );

    // Nobody's blocked task resumes for whoever claims it, who becomes its owner.
    let first = t.task(A, "factory", "First").await;
    let unowned = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Unowned", "blockers": [first] }),
        )
        .await;
    let (s, v) = t.patch(A, &unowned, json!({ "status": "blocked" })).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["owner"], Value::Null, "{v}");
    assert!(t.claim(A, &first).await.0.is_success());
    let (s, v) = t.done(A, &first, check(0)).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(B, &unowned).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(B)),
        "{v}"
    );
    let events = events_of(&t, &unowned).await;
    let event = events.last().unwrap();
    assert_eq!(
        event,
        &(
            "task_updated".to_owned(),
            json!({
                "fields": ["status", "owner"], "from": "blocked", "to": "doing",
                "owner": B, "previous_owner": null,
            })
        ),
        "{events:?}"
    );

    // Nobody's blocked task that also waits on an open ask, a date, or a verdict stays put.
    let blocker = t.task(A, "factory", "Blocker of the rest").await;
    let parked = |title: &'static str, body: &'static str| {
        let t = &t;
        let blocker = blocker.clone();
        async move {
            let id = t
                .task_with(
                    A,
                    json!({ "board": "factory", "title": title, "body": body,
                            "blockers": [blocker] }),
                )
                .await;
            let (s, v) = t.patch(A, &id, json!({ "status": "blocked" })).await;
            assert!(s.is_success(), "{v}");
            id
        }
    };
    let on_ask = parked("Waits on an ask", "").await;
    let dated = parked("Waits for a date", "").await;
    let proposal = parked("Proposed", "Proposal: cache the builds. Size S.").await;
    let later = (t.state.now() + TimeDelta::days(2)).to_rfc3339();
    let (s, v) = t.patch(A, &dated, json!({ "not_before": later })).await;
    assert!(s.is_success(), "{v}");
    assert!(t.claim(A, &blocker).await.0.is_success());
    let (s, v) = t.done(A, &blocker, check(0)).await;
    assert!(s.is_success(), "{v}");
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": on_ask, "kind": "decision",
                "question": "Go ahead?", "options": ["yes", "no"],
            })),
        )
        .await;
    for (id, says) in [
        (&on_ask, format!("ask #{}", ask["id"])),
        (&dated, "waits until".to_owned()),
        (&proposal, "proposal not yet accepted".to_owned()),
    ] {
        let (s, v) = t.claim(B, id).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid_transition")),
            "{v}"
        );
        assert!(v["message"].as_str().unwrap().contains(&says), "{v}");
        assert_eq!(t.get_task(id).await["status"], "blocked", "{v}");
    }

    // Resumes are not claims from ready.
    let stats = t.ok("GET", "/v1/stats?days=1", None, None).await;
    assert_eq!(stats["claims_refused"], 1, "{stats}");
}

#[tokio::test]
async fn claim_clears_caller_blocked_reason_on_unowned_task() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 10).await;
    t.register(B, Some(REPO), Some("main")).await;

    // (a) Unowned blocked task where the caller itself set blocked_reason and no ask,
    // holding blocker, or future not_before applies: claim succeeds, assigns owner, moves
    // to doing, and clears blocked_reason.
    let self_blocked = t.task(A, "factory", "Unowned self-blocked").await;
    let (s, v) = t
        .patch(
            A,
            &self_blocked,
            json!({ "status": "blocked", "blocked_reason": "waiting on external check" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["owner"], Value::Null, "{v}");
    let (s, v) = t.claim(A, &self_blocked).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (
            v["status"].as_str(),
            v["owner"].as_str(),
            v["blocked_reason"].is_null()
        ),
        (Some("doing"), Some(A), true),
        "{v}"
    );
    let events = events_of(&t, &self_blocked).await;
    assert_eq!(
        events.last().unwrap(),
        &(
            "task_updated".to_owned(),
            json!({
                "fields": ["status", "owner", "blocked_reason"],
                "from": "blocked",
                "to": "doing",
                "owner": A,
                "previous_owner": null,
            })
        ),
        "{events:?}"
    );

    // (c) Unowned blocked task where caller set blocked_reason and an ask is still open:
    // claim is refused naming the ask and keeps blocked_reason; once the ask is answered,
    // claim succeeds and clears blocked_reason.
    let with_ask = t.task(A, "factory", "Unowned user decision").await;
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": with_ask, "kind": "decision",
                "question": "Proceed?", "options": ["yes", "no"],
            })),
        )
        .await;
    let (s, v) = t
        .patch(
            A,
            &with_ask,
            json!({ "status": "blocked", "blocked_reason": format!("waiting on ask #{}", ask["id"]) }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["owner"], Value::Null, "{v}");
    let (s, v) = t.claim(A, &with_ask).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains(&format!("waits on ask #{}", ask["id"])),
        "{v}"
    );
    let kept = t.get_task(&with_ask).await;
    assert_eq!(
        (kept["status"].as_str(), kept["owner"].is_null()),
        (Some("blocked"), true),
        "{kept}"
    );
    assert!(kept["blocked_reason"].is_string(), "{kept}");
    // User answers the ask: caller's claim now resumes the task and clears blocked_reason.
    let bearer = format!("Bearer {}", t.user_token);
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/asks/{}/answer", ask["id"]),
            &[("authorization", bearer.as_str())],
            Some(json!({ "answer": "yes" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &with_ask).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (
            v["status"].as_str(),
            v["owner"].as_str(),
            v["blocked_reason"].is_null()
        ),
        (Some("doing"), Some(A), true),
        "{v}"
    );

    // Unowned self-blocked task still enforces holding blockers and future not_before.
    let gate = t.task(A, "factory", "Gate for unowned").await;
    let gated = t.task(A, "factory", "Unowned reason and blocker").await;
    let (s, v) = t
        .patch(
            A,
            &gated,
            json!({ "status": "blocked", "blocked_reason": "needs gate", "blockers": [gate] }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &gated).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&gate), "{v}");
    let kept = t.get_task(&gated).await;
    assert_eq!(
        (
            kept["status"].as_str(),
            kept["owner"].is_null(),
            kept["blocked_reason"].as_str()
        ),
        (Some("blocked"), true, Some("needs gate")),
        "{kept}"
    );

    let deferred = t.task(A, "factory", "Unowned reason and date").await;
    let later = (t.state.now() + TimeDelta::days(2)).to_rfc3339();
    let (s, v) = t
        .patch(
            A,
            &deferred,
            json!({ "status": "blocked", "blocked_reason": "defer", "not_before": later }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &deferred).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("waits until"),
        "{v}"
    );
    let kept = t.get_task(&deferred).await;
    assert_eq!(
        (
            kept["status"].as_str(),
            kept["owner"].is_null(),
            kept["blocked_reason"].as_str()
        ),
        (Some("blocked"), true, Some("defer")),
        "{kept}"
    );

    // (b) Unowned blocked task where another agent or the user set blocked_reason:
    // claim is still refused.
    let by_other = t.task(A, "factory", "Blocked by another agent").await;
    let (s, v) = t
        .patch(
            B,
            &by_other,
            json!({ "status": "blocked", "blocked_reason": "hold for migration" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &by_other).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("\"hold for migration\""),
        "{v}"
    );
    assert!(
        v["next"].as_str().unwrap().contains(&format!(
            "task_update {by_other} status=open, then task_claim {by_other}"
        )),
        "{v}"
    );
    let kept = t.get_task(&by_other).await;
    assert_eq!(
        (
            kept["status"].as_str(),
            kept["owner"].is_null(),
            kept["blocked_reason"].as_str()
        ),
        (Some("blocked"), true, Some("hold for migration")),
        "{kept}"
    );

    // Direct user session sets blocked_reason on an unowned task: no agent matches "user".
    let by_user = t.task(A, "factory", "Blocked by user").await;
    let ver = t.get_task(&by_user).await["version"].clone();
    let (s, v) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{by_user}"),
            &[("authorization", bearer.as_str())],
            Some(json!({
                "version": ver,
                "status": "blocked",
                "blocked_reason": "user hold",
            })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &by_user).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("\"user hold\""),
        "{v}"
    );
    let kept = t.get_task(&by_user).await;
    assert_eq!(
        (
            kept["status"].as_str(),
            kept["owner"].is_null(),
            kept["blocked_reason"].as_str()
        ),
        (Some("blocked"), true, Some("user hold")),
        "{kept}"
    );

    // Caller withdraws its own ask on an unowned self-blocked task: claim succeeds.
    let withdrawn = t.task(A, "factory", "Unowned withdrawn ask").await;
    let ask2 = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": withdrawn, "kind": "decision",
                "question": "Still needed?", "options": ["yes", "no"],
            })),
        )
        .await;
    let (s, v) = t
        .patch(
            A,
            &withdrawn,
            json!({ "status": "blocked", "blocked_reason": format!("waiting on ask #{}", ask2["id"]) }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    t.ok(
        "POST",
        &format!("/v1/asks/{}/withdraw", ask2["id"]),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let (s, v) = t.claim(A, &withdrawn).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (
            v["status"].as_str(),
            v["owner"].as_str(),
            v["blocked_reason"].is_null()
        ),
        (Some("doing"), Some(A), true),
        "{v}"
    );

    // If B updates blocked_reason after A set it on an unowned task, A is refused while
    // B (who last set it) can clear it on claim.
    let overwritten = t.task(A, "factory", "Overwritten reason").await;
    let (s, v) = t
        .patch(
            A,
            &overwritten,
            json!({ "status": "blocked", "blocked_reason": "A hold" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t
        .patch(
            B,
            &overwritten,
            json!({ "status": "blocked", "blocked_reason": "B hold" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &overwritten).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("\"B hold\""), "{v}");
    let (s, v) = t.claim(B, &overwritten).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (
            v["status"].as_str(),
            v["owner"].as_str(),
            v["blocked_reason"].is_null()
        ),
        (Some("doing"), Some(B), true),
        "{v}"
    );
}

#[tokio::test]
async fn claim_of_a_parked_task_keeps_the_doing_limit_and_stale_owners() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 1).await;
    let reviewed = task_in(&t, TaskStatus::Review).await;
    let busy = t.task(A, "factory", "Busy").await;
    assert!(t.claim(A, &busy).await.0.is_success());

    // At the doing limit, the owner's resume is refused like a claim.
    let (s, v) = t.claim(A, &reviewed).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&busy), "{v}");
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains(&format!("then claim {reviewed}")),
        "{v}"
    );
    assert_eq!(t.get_task(&reviewed).await["status"], "review", "{v}");

    // A stale owner's parked task is taken, not claimed.
    t.advance(stale_after() + TimeDelta::hours(1));
    t.register(B, Some(REPO), Some("main")).await;
    let (s, v) = t.claim(B, &reviewed).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["next"].as_str().unwrap().contains("take=true"), "{v}");
    assert!(v["message"].as_str().unwrap().contains("stale"), "{v}");
}

/// `POST /done` as `agent` with `take`.
async fn done_take(t: &T, agent: &str, task: &str, evidence: Value) -> (u16, Value) {
    let version = t.get_task(task).await["version"].clone();
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{task}/done"),
            Some(agent),
            Some(json!({ "agent": agent, "version": version, "evidence": evidence, "take": true })),
        )
        .await;
    (s.as_u16(), v)
}

#[tokio::test]
async fn done_with_take_closes_a_stale_owners_review_task_outside_the_doing_limit() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 1).await;
    t.set_parallel_tasks("factory", 2).await;
    let reviewed = task_in(&t, TaskStatus::Review).await;
    let parked = task_in(&t, TaskStatus::Blocked).await;
    let closed = task_in(&t, TaskStatus::Done).await;
    // A task that B created, so B stands in for its owner once the owner's session ends.
    let created = t.task(B, "factory", "Created by the closer").await;
    assert!(t.claim(A, &created).await.0.is_success());
    let (s, v) = t.patch(A, &created, json!({ "status": "review" })).await;
    assert!(s.is_success(), "{v}");
    let working = task_in(&t, TaskStatus::Doing).await;
    let pr = json!([{ "kind": "pr", "value": "https://example.com/pull/1" }]);

    // While the owner is live, take does not pass it by.
    let (s, v) = done_take(&t, B, &reviewed, pr.clone()).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    assert!(
        v["message"].as_str().unwrap().contains("take refused"),
        "{v}"
    );

    end_session(&t, A).await;
    t.advance(stale_after() + TimeDelta::hours(1));
    t.register(B, Some(REPO), Some("main")).await;
    // A coordinator runs the board, so only staleness lets B close A's task.
    t.register(C, Some(REPO), Some("main")).await;
    let lease_until = (t.state.now() + TimeDelta::days(1)).timestamp_millis();
    t.exec(&format!(
        "UPDATE boards SET coordinator = '{C}', coordinator_device = 'mac', \
         coordinator_expires_at = {lease_until} WHERE slug = 'factory'"
    ));
    let umbrella = t.task(B, "factory", "Umbrella").await;
    assert!(t.claim(B, &umbrella).await.0.is_success());

    // A claim that starts work keeps the doing limit, also as a take.
    let (s, v) = take(&t, B, &reviewed).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    assert!(v["message"].as_str().unwrap().contains(&umbrella), "{v}");
    // The refusal names the one-step close, for a task in review only.
    let one_step = format!("task_done {reviewed} take=true");
    assert!(v["next"].as_str().unwrap().contains(&one_step), "{v}");
    let (s, v) = take(&t, B, &working).await;
    assert_eq!(s, 409, "{v}");
    assert!(!v["next"].as_str().unwrap().contains("take=true"), "{v}");

    // Without take, done is the owner's; with it, the closer shows the work landed.
    let (s, v) = t.done(B, &reviewed, pr.clone()).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(v["next"].as_str().unwrap().contains(&one_step), "{v}");
    let commit = json!([{ "kind": "commit", "value": "abc1234" }]);
    for evidence in [commit.clone(), check(1)] {
        let (s, v) = done_take(&t, B, &reviewed, evidence).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (400, Some("evidence_required")),
            "{v}"
        );
    }
    assert_eq!(t.get_task(&reviewed).await["status"], "review");

    // Only a task in review closes this way: one in progress is taken first.
    let (s, v) = done_take(&t, B, &working, pr.clone()).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["next"].as_str().unwrap().contains("take=true"), "{v}");
    assert_eq!(t.get_task(&working).await["owner"], A);
    for (task, status) in [(&parked, "blocked"), (&closed, "done")] {
        let (s, v) = done_take(&t, B, task, pr.clone()).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (400, Some("invalid_transition")),
            "{v}"
        );
        let now = t.get_task(task).await;
        assert_eq!(
            (now["status"].as_str(), now["owner"].as_str()),
            (Some(status), Some(A))
        );
    }

    // A stand-in closes the task as its owner may, stale or not: no take is logged, the
    // owner stays, and any evidence does.
    let (s, v) = done_take(&t, B, &created, commit).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(A)),
        "{v}"
    );
    let events = events_of(&t, &created).await;
    assert!(events.iter().all(|(k, _)| k != "task_taken"), "{events:?}");

    // One call closes it, with the closer as owner, while its own task stays in doing.
    let (s, v) = done_take(&t, B, &reviewed, pr.clone()).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(B)),
        "{v}"
    );
    assert_eq!(t.get_task(&umbrella).await["status"], "doing");
    let events = events_of(&t, &reviewed).await;
    let kinds: Vec<&str> = events
        .iter()
        .rev()
        .take(2)
        .map(|(k, _)| k.as_str())
        .collect();
    assert_eq!(kinds, ["task_done", "task_taken"], "{events:?}");
    assert_eq!(
        events[events.len() - 2].1,
        json!({ "from": A, "status": "review" }),
        "{events:?}"
    );

    // On the caller's own task, take changes nothing.
    let (s, v) = done_take(&t, B, &umbrella, check(0)).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["status"], "done", "{v}");
}

#[tokio::test]
async fn done_with_take_closes_a_left_owners_review_task_on_a_board_nobody_runs() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 3).await;
    let pr = json!([{ "kind": "pr", "value": "https://example.com/pull/1" }]);
    let refused = |s: u16, v: &Value| {
        assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    };
    let closed_by_b = |s: u16, v: &Value| {
        assert_eq!(s, 200, "{v}");
        assert_eq!(
            (v["status"].as_str(), v["owner"].as_str()),
            (Some("done"), Some(B)),
            "{v}"
        );
    };
    let ended = task_in(&t, TaskStatus::Review).await;
    let unseen = task_in(&t, TaskStatus::Review).await;
    let working = task_in(&t, TaskStatus::Doing).await;
    let umbrella = t.task(B, "factory", "Umbrella").await;
    assert!(t.claim(B, &umbrella).await.0.is_success());
    // Managed worker callers exercise the non-interactive left-owner / nobody-runs path.
    start_managed_worker(&t, B).await;

    // The owner was seen a moment ago and its session runs: the task stays its own.
    let (s, v) = done_take(&t, B, &ended, pr.clone()).await;
    refused(s, &v);
    assert!(v["next"].as_str().unwrap().contains("1h unseen"), "{v}");

    // An hour unseen, with no end hook: the owner left, long before it is stale.
    t.advance(TimeDelta::minutes(61));
    t.register(B, Some(REPO), Some("main")).await;
    assert_eq!(t.get_task(&unseen).await["owner_stale"], false);
    // Done without take names the one-step close.
    let (s, v) = t.done(B, &unseen, pr.clone()).await;
    assert_eq!(s.as_u16(), 403, "{v}");
    let one_step = format!("task_done {unseen} take=true");
    assert!(v["next"].as_str().unwrap().contains(&one_step), "{v}");
    // The closer still shows that the work landed, and a task in progress is not closed.
    let commit = json!([{ "kind": "commit", "value": "abc1234" }]);
    let (s, v) = done_take(&t, B, &unseen, commit).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("evidence_required")),
        "{v}"
    );
    // A take that starts work keeps the wait until the owner is stale.
    let (s, v) = take(&t, B, &unseen).await;
    refused(s, &v);
    let (s, v) = done_take(&t, B, &unseen, pr.clone()).await;
    closed_by_b(s, &v);
    assert_eq!(t.get_task(&umbrella).await["status"], "doing");
    let events = events_of(&t, &unseen).await;
    assert!(events.iter().any(|(k, _)| k == "task_taken"), "{events:?}");
    // A task still in doing closes the same way, once its work has landed.
    let (s, v) = take(&t, B, &working).await;
    refused(s, &v);
    let (s, v) = done_take(&t, B, &working, pr.clone()).await;
    closed_by_b(s, &v);

    // An idle owner waits, on CI or on the user: it has not left.
    t.register(A, Some(REPO), Some("main")).await;
    let waiting = task_in(&t, TaskStatus::Review).await;
    let state = format!("/v1/agents/{A}/state");
    t.ok("POST", &state, Some(A), Some(json!({ "state": "idle" })))
        .await;
    t.advance(TimeDelta::minutes(61));
    t.register(B, Some(REPO), Some("main")).await;
    let (s, v) = done_take(&t, B, &waiting, pr.clone()).await;
    refused(s, &v);

    // An owner held by a usage limit comes back at the reset, so it has not left.
    let held = t.task(B, "factory", "Held by the limit").await;
    t.register(A, Some(REPO), Some("main")).await;
    assert!(t.claim(A, &held).await.0.is_success());
    let (s, v) = t.patch(A, &held, json!({ "status": "review" })).await;
    assert!(s.is_success(), "{v}");
    let reset = (t.state.now() + TimeDelta::hours(4)).to_rfc3339();
    t.ok(
        "POST",
        &format!("/v1/agents/{A}/state"),
        Some(A),
        Some(json!({ "state": "paused", "paused_until": reset })),
    )
    .await;
    t.advance(TimeDelta::minutes(61));
    t.register(B, Some(REPO), Some("main")).await;
    let (s, v) = done_take(&t, B, &held, pr.clone()).await;
    refused(s, &v);

    // An ended session has left at once. Only an agent on the board's repositories closes
    // its task for a managed worker.
    t.register(A, Some(REPO), Some("main")).await;
    end_session(&t, A).await;
    let far = "claude:far";
    t.register(far, Some("github.com/example/other"), Some("main"))
        .await;
    start_managed_worker(&t, far).await;
    let (s, v) = done_take(&t, far, &ended, pr.clone()).await;
    refused(s, &v);
    let (s, v) = done_take(&t, B, &ended, pr.clone()).await;
    closed_by_b(s, &v);

    // On a board that a coordinator runs, the coordinator closes it: managed workers wait.
    let run = t.task(A, "factory", "On a board with a coordinator").await;
    t.register(A, Some(REPO), Some("main")).await;
    assert!(t.claim(A, &run).await.0.is_success());
    let (s, v) = t.patch(A, &run, json!({ "status": "review" })).await;
    assert!(s.is_success(), "{v}");
    end_session(&t, A).await;
    t.register("claude:other", Some(REPO), Some("main")).await;
    start_managed_worker(&t, "claude:other").await;
    let lease_until = (t.state.now() + TimeDelta::days(1)).timestamp_millis();
    t.exec(&format!(
        "UPDATE boards SET coordinator = '{B}', coordinator_device = 'mac', \
         coordinator_expires_at = {lease_until} WHERE slug = 'factory'"
    ));
    let (s, v) = done_take(&t, "claude:other", &run, pr.clone()).await;
    refused(s, &v);
    assert!(!v["next"].as_str().unwrap().contains("nobody runs"), "{v}");

    // So does the daemon, on a board that it dispatches.
    t.exec(
        "UPDATE boards SET coordinator = NULL, coordinator_device = NULL, \
         coordinator_expires_at = NULL WHERE slug = 'factory'",
    );
    let dispatch = json!({ "autopilot": true, "dispatch": "daemon" });
    t.ok("PATCH", "/v1/boards/factory", None, Some(dispatch))
        .await;
    let (s, v) = done_take(&t, "claude:other", &run, pr.clone()).await;
    refused(s, &v);
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": false })),
    )
    .await;
    let (s, v) = done_take(&t, "claude:other", &run, pr).await;
    assert_eq!(s, 200, "{v}");
}

#[tokio::test]
async fn done_with_take_closes_review_after_managed_worker_or_review_pass() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 3).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true, "dispatch": "daemon" })),
    )
    .await;
    let pr = json!([{ "kind": "pr", "value": "https://example.com/pull/42" }]);
    let commit = json!([{ "kind": "commit", "value": "abc1234" }]);
    let refused = |s: u16, v: &Value| {
        assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    };
    let set_state = |agent: &'static str, body: Value| {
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
    let create_managed_run = |task_id: &str, kind: &str, agent: &str| {
        let t = &t;
        let task_id = task_id.to_owned();
        let kind = kind.to_owned();
        let agent = agent.to_owned();
        async move {
            let v = t
                .ok(
                    "POST",
                    "/v1/runs",
                    None,
                    Some(json!({
                        "task_id": task_id,
                        "kind": kind,
                        "origin": "managed",
                        "device": "mac",
                        "runner": "t3",
                        "agent_id": agent,
                        "state": "running",
                        "lease_ttl_secs": 300,
                    })),
                )
                .await;
            v["id"].as_str().unwrap().to_owned()
        }
    };
    let finish_run = |run_id: &str, state: &str| {
        let t = &t;
        let run_id = run_id.to_owned();
        let state = state.to_owned();
        async move {
            t.ok(
                "PATCH",
                &format!("/v1/runs/{run_id}"),
                None,
                Some(json!({ "state": state })),
            )
            .await;
        }
    };

    // 1. Autopilot review task whose managed worker run succeeded and settled idle (<24h):
    // Keep B as a managed worker so this test isolates `review_takeable_after_managed_work`
    // separately from interactive recovery.
    start_managed_worker(&t, B).await;
    let managed = task_in(&t, TaskStatus::Review).await;
    let worker_run = create_managed_run(&managed, "worker", A).await;
    // While the managed worker run is still live, done --take is refused.
    let (s, v) = done_take(&t, B, &managed, pr.clone()).await;
    refused(s, &v);
    // Finish the managed worker run -> server transitions the t3 owner from running to idle;
    // if the owner is actively resumed back to running interactively, done --take is refused.
    finish_run(&worker_run, "succeeded").await;
    set_state(A, json!({ "state": "running" })).await;
    let (s, v) = done_take(&t, B, &managed, pr.clone()).await;
    refused(s, &v);
    // Owner A pauses for a future reset -> still refused, even if its session then ends.
    let reset = (t.state.now() + TimeDelta::hours(4)).to_rfc3339();
    set_state(A, json!({ "state": "paused", "paused_until": reset })).await;
    let (s, v) = done_take(&t, B, &managed, pr.clone()).await;
    refused(s, &v);
    set_state(A, json!({ "state": "ended" })).await;
    let (s, v) = done_take(&t, B, &managed, pr.clone()).await;
    refused(s, &v);
    // Owner A settles idle (clears paused_until), but a delegated T3 child is still running -> refused.
    set_state(A, json!({ "state": "idle" })).await;
    let child = "t3:alpha-child";
    register_delegated(&t, child, A).await;
    let (s, v) = done_take(&t, B, &managed, pr.clone()).await;
    refused(s, &v);
    set_state(child, json!({ "state": "ended" })).await;
    // A live managed review judge is running on the task -> refused.
    let reviewer = "t3:reviewer";
    t.register(reviewer, Some(REPO), Some("main")).await;
    let review_run = create_managed_run(&managed, "review", reviewer).await;
    let (s, v) = done_take(&t, B, &managed, pr.clone()).await;
    refused(s, &v);
    finish_run(&review_run, "succeeded").await;

    // Now no live managed run exists and A is idle (<24h, not stale):
    assert_eq!(t.get_task(&managed).await["owner_stale"], false);
    // Done without take names the one-step close hint.
    let (s, v) = t.done(B, &managed, pr.clone()).await;
    assert_eq!(s.as_u16(), 403, "{v}");
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains(&format!("task_done {managed} take=true")),
        "{v}"
    );
    // Evidence (pr or passed check) is still required, and /take (starting work) stays refused.
    let (s, v) = done_take(&t, B, &managed, commit.clone()).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("evidence_required")),
        "{v}"
    );
    let (s, v) = take(&t, B, &managed).await;
    refused(s, &v);
    // An interactive agent even on another repo closes it cleanly with pr evidence.
    let far = "claude:far";
    t.register(far, Some("github.com/example/other"), Some("main"))
        .await;
    let (s, v) = done_take(&t, far, &managed, pr.clone()).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(far)),
        "{v}"
    );
    let events = events_of(&t, &managed).await;
    assert!(events.iter().any(|(k, _)| k == "task_taken"), "{events:?}");

    // 2. A doing task is never closed this way even if the owner had a terminal managed worker.
    t.register(A, Some(REPO), Some("main")).await;
    let in_progress = task_in(&t, TaskStatus::Doing).await;
    let doing_run = create_managed_run(&in_progress, "worker", A).await;
    finish_run(&doing_run, "succeeded").await;
    set_state(A, json!({ "state": "idle" })).await;
    let (s, v) = done_take(&t, B, &in_progress, pr.clone()).await;
    refused(s, &v);

    // 3. A terminal managed worker run for a *different* agent does not unlock A's unreviewed task.
    t.register(A, Some(REPO), Some("main")).await;
    let interactive = task_in(&t, TaskStatus::Review).await;
    set_state(A, json!({ "state": "idle" })).await;
    let other_worker = "t3:earlier-worker";
    t.register(other_worker, Some(REPO), Some("main")).await;
    let earlier_run = create_managed_run(&interactive, "worker", other_worker).await;
    finish_run(&earlier_run, "failed").await;
    let (s, v) = done_take(&t, B, &interactive, pr.clone()).await;
    refused(s, &v);

    // 4. A standing `review: pass` from a registered review run unlocks done --take even without
    //    a managed worker run (e.g. pre-managed owner), while `review: fail` does not.
    let fail_review = create_managed_run(&interactive, "review", reviewer).await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{interactive}/notes"),
        Some(reviewer),
        Some(json!({ "agent": reviewer, "kind": "decision", "text": "review: fail — needs test" })),
    )
    .await;
    finish_run(&fail_review, "succeeded").await;
    let (s, v) = done_take(&t, B, &interactive, pr.clone()).await;
    refused(s, &v);

    let pass_review = create_managed_run(&interactive, "review", reviewer).await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{interactive}/notes"),
        Some(reviewer),
        Some(json!({ "agent": reviewer, "kind": "decision", "text": "review: pass — LGTM" })),
    )
    .await;
    // Still refused while the review run is live; succeeds once it finishes.
    let (s, v) = done_take(&t, B, &interactive, pr.clone()).await;
    refused(s, &v);
    finish_run(&pass_review, "succeeded").await;
    let (s, v) = done_take(&t, far, &interactive, pr.clone()).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(far)),
        "{v}"
    );

    // 5. A queued managed worker cancelled before starting (started_at IS NULL) does NOT unlock
    //    done --take, whereas a preempted managed worker run or a running owner that went unseen
    //    past owner_left_secs does.
    t.register(A, Some(REPO), Some("main")).await;
    let queued_only = task_in(&t, TaskStatus::Review).await;
    set_state(A, json!({ "state": "idle" })).await;
    let queued_id = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": queued_only,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "t3",
                "agent_id": A,
                "state": "queued",
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    finish_run(&queued_id, "cancelled").await;
    let (s, v) = done_take(&t, B, &queued_only, pr.clone()).await;
    refused(s, &v);

    // A preempted managed worker run (which did start) unlocks done --take even if owner A
    // was resumed back to running once it has been unseen past owner_left_secs (61m).
    t.register(A, Some(REPO), Some("main")).await;
    let preempted = task_in(&t, TaskStatus::Review).await;
    let preempted_run = create_managed_run(&preempted, "worker", A).await;
    finish_run(&preempted_run, "preempted").await;
    set_state(A, json!({ "state": "running" })).await;
    // Still refused while A was just seen running.
    let (s, v) = done_take(&t, B, &preempted, pr.clone()).await;
    refused(s, &v);
    // Past owner_left_secs (61m) with no end hook -> owner_left allows done --take.
    t.advance(TimeDelta::minutes(61));
    t.register(B, Some(REPO), Some("main")).await;
    assert_eq!(t.get_task(&preempted).await["owner_stale"], false);
    let (s, v) = done_take(&t, B, &preempted, pr).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(B)),
        "{v}"
    );
}

#[tokio::test]
async fn a_left_owners_task_is_dropped_with_a_reason_on_a_board_nobody_runs() {
    let t = setup().await;
    let drop = |reason: Option<&str>| match reason {
        Some(reason) => json!({ "status": "dropped", "reason": reason }),
        None => json!({ "status": "dropped" }),
    };
    let forbidden = |s: u16, v: &Value| {
        assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
        assert!(
            !v["message"]
                .as_str()
                .unwrap()
                .contains("while its session runs"),
            "{v}"
        );
    };
    let parked = task_in(&t, TaskStatus::Blocked).await;
    let why = "superseded by the new design";
    start_managed_worker(&t, B).await;

    // The owner's session runs: the task is its own.
    let (s, v) = patch_as(&t, B, false, &parked, drop(Some(why))).await;
    forbidden(s, &v);
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("its session is running"),
        "{v}"
    );

    // An idle owner waits, on CI or on the user: it has not left.
    let state = format!("/v1/agents/{A}/state");
    t.ok("POST", &state, Some(A), Some(json!({ "state": "idle" })))
        .await;
    t.advance(TimeDelta::hours(2));
    t.register(B, Some(REPO), Some("main")).await;
    let (s, v) = patch_as(&t, B, false, &parked, drop(Some(why))).await;
    forbidden(s, &v);

    // Its session ended: it has left, long before it is stale.
    t.register(A, Some(REPO), Some("main")).await;
    end_session(&t, A).await;
    t.advance(TimeDelta::minutes(5));
    t.register(B, Some(REPO), Some("main")).await;
    assert_eq!(t.get_task(&parked).await["owner_stale"], false);

    // An agent off the board's repositories (as a managed worker) may not drop it.
    let far = "claude:far";
    t.register(far, Some("github.com/example/other"), Some("main"))
        .await;
    start_managed_worker(&t, far).await;
    let (s, v) = patch_as(&t, far, false, &parked, drop(Some(why))).await;
    forbidden(s, &v);
    assert!(v["message"].as_str().unwrap().contains("has ended"), "{v}");

    // On a board that a coordinator runs, the coordinator drops it: others wait.
    let lease_until = (t.state.now() + TimeDelta::days(1)).timestamp_millis();
    t.register("t3:coord", Some(REPO), Some("main")).await;
    t.exec(&format!(
        "UPDATE boards SET coordinator = 't3:coord', coordinator_device = 'mac', \
         coordinator_expires_at = {lease_until} WHERE slug = 'factory'"
    ));
    let (s, v) = patch_as(&t, B, false, &parked, drop(Some(why))).await;
    forbidden(s, &v);
    assert!(!v["next"].as_str().unwrap().contains("nobody runs"), "{v}");
    t.exec(
        "UPDATE boards SET coordinator = NULL, coordinator_device = NULL, \
         coordinator_expires_at = NULL WHERE slug = 'factory'",
    );

    // A take or a move that starts work still waits until the owner is stale, and the
    // refusals name the drop.
    let (s, v) = take(&t, B, &parked).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    assert!(v["next"].as_str().unwrap().contains("reason=<why>"), "{v}");
    let (s, v) = patch_as(&t, B, false, &parked, json!({ "status": "doing" })).await;
    forbidden(s, &v);
    assert!(v["next"].as_str().unwrap().contains("reason=<why>"), "{v}");

    // The drop needs a reason, and a blank one counts as none.
    for reason in [None, Some("  ")] {
        let (s, v) = patch_as(&t, B, false, &parked, drop(reason)).await;
        assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
        let hint = format!("task_update {parked} status=dropped reason=<why>");
        assert!(v["next"].as_str().unwrap().contains(&hint), "{v}");
    }
    // A reason is only for a drop.
    let (s, v) = patch_as(
        &t,
        B,
        false,
        &parked,
        json!({ "status": "review", "reason": why }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    assert_eq!(t.get_task(&parked).await["status"], "blocked");

    // With the reason, the drop goes through and records why.
    let (s, v) = patch_as(&t, B, false, &parked, drop(Some(why))).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["status"], "dropped", "{v}");
    let detail = t
        .ok("GET", &format!("/v1/tasks/{parked}"), None, None)
        .await;
    let notes = detail["notes"].as_array().unwrap();
    assert!(
        notes
            .iter()
            .any(|n| n["kind"] == "decision" && n["text"] == why && n["agent"] == B),
        "{notes:?}"
    );
    let events = events_of(&t, &parked).await;
    let dropped = events
        .iter()
        .rev()
        .find(|(k, _)| k == "task_updated")
        .unwrap();
    assert_eq!(dropped.1["left_owner"], A, "{events:?}");
    assert_eq!(dropped.1["to"], "dropped", "{events:?}");
}

#[tokio::test]
async fn the_owner_drops_its_task_with_a_reason_kept_as_a_note() {
    let t = setup().await;
    let id = task_in(&t, TaskStatus::Doing).await;
    let (s, v) = patch_as(
        &t,
        A,
        false,
        &id,
        json!({ "status": "dropped", "reason": "done elsewhere" }),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let notes = detail["notes"].as_array().unwrap();
    assert!(
        notes
            .iter()
            .any(|n| n["kind"] == "decision" && n["text"] == "done elsewhere"),
        "{notes:?}"
    );
    let events = events_of(&t, &id).await;
    assert!(
        events.iter().all(|(_, p)| p.get("left_owner").is_none()),
        "{events:?}"
    );

    // A reason sent again for the task already dropped changes nothing else, but is kept.
    let (s, v) = patch_as(
        &t,
        A,
        false,
        &id,
        json!({ "status": "dropped", "reason": "superseded by the new plan" }),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let decisions: Vec<_> = detail["notes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|n| n["kind"] == "decision")
        .map(|n| n["text"].as_str().unwrap())
        .collect();
    assert_eq!(
        decisions,
        ["done elsewhere", "superseded by the new plan"],
        "{detail}"
    );

    // A reason meant for a block is pointed at blocked_reason.
    let other = task_in(&t, TaskStatus::Doing).await;
    let (s, v) = patch_as(
        &t,
        A,
        false,
        &other,
        json!({ "status": "blocked", "reason": "waits on CI" }),
    )
    .await;
    assert_eq!(s, 400, "{v}");
    assert_eq!(v["code"], "invalid", "{v}");
    assert!(
        v["next"].as_str().unwrap().contains("blocked_reason"),
        "{v}"
    );
}

#[tokio::test]
async fn fifty_concurrent_claims_have_one_winner() {
    let t = T::new();
    t.board("factory", &[]).await;
    let agents: Vec<String> = (0..50).map(|i| format!("claude:racer-{i}")).collect();
    for agent in &agents {
        t.register(agent, None, None).await;
    }
    let id = t.task(&agents[0], "factory", "Contested").await;
    let t = std::sync::Arc::new(t);
    let mut handles = Vec::new();
    for agent in agents.clone() {
        let t = t.clone();
        let id = id.clone();
        handles.push(tokio::spawn(async move { t.claim(&agent, &id).await }));
    }
    let mut winners = Vec::new();
    let mut refused = 0;
    for handle in handles {
        let (status, value) = handle.await.unwrap();
        match status.as_u16() {
            200 => winners.push(value["owner"].as_str().unwrap().to_owned()),
            409 => {
                assert_eq!(value["code"], "claim_refused");
                refused += 1;
            }
            other => panic!("unexpected {other}: {value}"),
        }
    }
    assert_eq!(winners.len(), 1);
    assert_eq!(refused, 49);
    let task = t.get_task(&id).await;
    assert_eq!(task["owner"].as_str(), Some(winners[0].as_str()));
    assert_eq!(task["version"], 2);
    assert_eq!(
        t.count("SELECT COUNT(*) FROM events WHERE type = 'task_claimed'"),
        1
    );
}

#[tokio::test]
async fn stale_owners_can_be_taken_over() {
    let t = setup().await;
    let id = t.task(A, "factory", "Long job").await;
    assert!(t.claim(A, &id).await.0.is_success());

    t.advance(stale_after() - TimeDelta::hours(1));
    t.register(B, Some(REPO), Some("main")).await;
    start_managed_worker(&t, B).await;
    assert_eq!(t.get_task(&id).await["owner_stale"], false);
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{id}/take"),
            Some(B),
            Some(json!({ "agent": B })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused"))
    );
    let after = format!("after {}h unseen", stale_after().num_hours());
    assert!(v["message"].as_str().unwrap().contains(&after), "{v}");

    t.advance(TimeDelta::hours(1) + TimeDelta::minutes(1));
    let task = t.get_task(&id).await;
    assert_eq!(task["owner_stale"], true);
    assert_eq!(task["ready"], false, "doing is never ready");
    // A plain claim points at take.
    let (s, v) = t.claim(B, &id).await;
    assert_eq!(s.as_u16(), 400);
    assert!(v["next"].as_str().unwrap().contains("take=true"), "{v}");

    let taken = t
        .ok(
            "POST",
            &format!("/v1/tasks/{id}/take"),
            Some(B),
            Some(json!({ "agent": B })),
        )
        .await;
    assert_eq!(
        (taken["owner"].as_str(), taken["status"].as_str()),
        (Some(B), Some("doing"))
    );
    assert_eq!(taken["owner_stale"], false);
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let taken_event = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "task_taken")
        .unwrap();
    assert_eq!(taken_event["payload"]["from"], A);
    assert_eq!(taken_event["actor"], B);
    let stats = t.ok("GET", "/v1/stats", None, None).await;
    assert_eq!(stats["tasks_taken_stale"], 1);

    // A paused agent stays live until its reset time, so its tasks are not stale.
    let other = t.task(B, "factory", "Paused owner").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{id}/release"),
        Some(B),
        Some(json!({ "agent": B })),
    )
    .await;
    assert!(t.claim(B, &other).await.0.is_success());
    let until = (t.state.now() + stale_after() + TimeDelta::hours(6)).to_rfc3339();
    t.ok(
        "POST",
        &format!("/v1/agents/{B}/state"),
        Some(B),
        Some(json!({ "state": "paused", "paused_until": until })),
    )
    .await;
    t.advance(stale_after() + TimeDelta::hours(1));
    assert_eq!(t.get_task(&other).await["owner_stale"], false);
    t.advance(TimeDelta::hours(6));
    assert_eq!(t.get_task(&other).await["owner_stale"], true);
}

#[tokio::test]
async fn ready_is_computed_from_blockers_and_owners() {
    let t = setup().await;
    let blocker = t.task(A, "factory", "Blocker").await;
    let waiting = t
        .task_with(A, json!({ "board": "factory", "title": "Waiting", "blockers": [blocker], "priority": "p1" }))
        .await;
    assert_eq!(t.get_task(&waiting).await["ready"], false);
    assert_eq!(t.get_task(&blocker).await["ready"], true);
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["counts"]["ready"], 1);
    assert_eq!(board["counts"]["open"], 2);

    assert!(t.claim(A, &blocker).await.0.is_success());
    assert!(t.done(A, &blocker, check(0)).await.0.is_success());
    assert_eq!(t.get_task(&waiting).await["ready"], true);
    let ready = t
        .ok("GET", "/v1/tasks?board=factory&ready=true", None, None)
        .await;
    assert_eq!(ready.as_array().unwrap().len(), 1);
    assert_eq!(ready[0]["id"], waiting.as_str());

    // Moving a blocked task back to open clears its owner, so it is ready again.
    assert!(t.claim(B, &waiting).await.0.is_success());
    t.patch(
        B,
        &waiting,
        json!({ "status": "blocked", "blocked_reason": "need input" }),
    )
    .await;
    let reopened = t.patch(B, &waiting, json!({ "status": "open" })).await.1;
    assert_eq!(reopened["owner"], json!(null));
    assert_eq!(reopened["ready"], true);

    // An open task whose owner is live (a row from before that rule) is not ready; once
    // the owner is stale it is.
    t.exec(&format!(
        "UPDATE tasks SET owner = '{B}' WHERE id = '{waiting}'"
    ));
    assert_eq!(t.get_task(&waiting).await["ready"], false);
    t.advance(stale_after() + TimeDelta::hours(1));
    t.register(A, Some(REPO), Some("main")).await;
    assert_eq!(t.get_task(&waiting).await["ready"], true);

    let mine = t.ok("GET", "/v1/tasks?mine=true", Some(B), None).await;
    assert_eq!(mine.as_array().unwrap().len(), 1);
    let (s, _) = t.call("GET", "/v1/tasks?mine=true", None, None).await;
    assert_eq!(s.as_u16(), 400);
}

#[tokio::test]
async fn versions_must_match() {
    let t = setup().await;
    let id = t.task(A, "factory", "Versioned").await;
    let (s, v) = t
        .patch(A, &id, json!({ "title": "Versioned twice", "version": 1 }))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["version"], 2);
    let (s, v) = t
        .patch(A, &id, json!({ "title": "Stale write", "version": 1 }))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("version_conflict"))
    );
    assert!(v["next"].as_str().unwrap().contains("version 2"), "{v}");
    assert_eq!(t.get_task(&id).await["title"], "Versioned twice");

    assert!(t.claim(A, &id).await.0.is_success());
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{id}/done"),
            Some(A),
            Some(json!({ "agent": A, "version": 2, "evidence": check(0) })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("version_conflict"))
    );
}

#[tokio::test]
async fn blockers_exist_and_stay_acyclic_across_boards() {
    let t = setup().await;
    t.board("other", &[]).await;
    let a = t.task(A, "factory", "A").await;
    let b = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "B", "blockers": [a] }),
        )
        .await;
    let c = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "C", "blockers": [b] }),
        )
        .await;
    let foreign = t.task(A, "other", "Elsewhere").await;

    let (s, v) = t.patch(A, &a, json!({ "blockers": [c] })).await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert!(v["message"].as_str().unwrap().contains("cycle"), "{v}");
    let (s, v) = t.patch(A, &a, json!({ "blockers": [a] })).await;
    assert_eq!(s.as_u16(), 400, "{v}");
    // A blocker on another board is accepted, and a cycle through it is still refused.
    let (s, v) = t.patch(A, &a, json!({ "blockers": [foreign] })).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["blockers"], json!([foreign]));
    let (s, v) = t.patch(A, &foreign, json!({ "blockers": [c] })).await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert!(v["message"].as_str().unwrap().contains("cycle"), "{v}");
    let (s, v) = t
        .call(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "title": "Ghost", "blockers": ["other-99"],
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert!(v["next"].as_str().unwrap().contains("board=other"), "{v}");
    // A mistyped board is named as missing rather than listed.
    let (s, v) = t.patch(A, &a, json!({ "blockers": ["facotry-1"] })).await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert!(
        v["next"].as_str().unwrap().contains("no board facotry"),
        "{v}"
    );
    t.patch(A, &a, json!({ "blockers": [] })).await;
    let (s, v) = t
        .call(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "title": "Ghost", "blockers": ["factory-99"],
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 400, "{v}");

    let detail = t.ok("GET", &format!("/v1/tasks/{a}"), None, None).await;
    assert_eq!(detail["blocks"], json!([b]));
    let v = t.patch(A, &c, json!({ "blockers": [a, b] })).await.1;
    assert_eq!(v["blockers"], json!([a, b]));
    // The same set in another order changes nothing.
    let version = v["version"].clone();
    let v = t.patch(A, &c, json!({ "blockers": [b, a] })).await.1;
    assert_eq!((&v["version"], &v["blockers"]), (&version, &json!([a, b])));
}

#[tokio::test]
async fn titles_and_text_are_checked() {
    let t = setup().await;
    for title in ["", "two\nlines", &"x".repeat(defaults().title_chars + 1)] {
        let (s, v) = t
            .call(
                "POST",
                "/v1/tasks",
                Some(A),
                Some(json!({ "agent": A, "board": "factory", "title": title })),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid")),
            "{title:?}"
        );
    }
    let id = t.task(A, "factory", "Note me").await;
    let (s, _) = t
        .call(
            "POST",
            &format!("/v1/tasks/{id}/notes"),
            Some(A),
            Some(json!({
                "agent": A, "kind": "finding", "text": "x".repeat(defaults().note_chars + 1),
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 400);
    // Safety ceilings: notes take 16,000 characters and titles take 300.
    assert_eq!(
        (defaults().note_chars, defaults().title_chars),
        (16000, 300)
    );
    t.task(A, "factory", &"x".repeat(300)).await;
    let (s, v) = t
        .call(
            "PATCH",
            &format!("/v1/tasks/{id}"),
            Some(A),
            Some(json!({
                "agent": A, "version": t.get_task(&id).await["version"], "title": "y".repeat(300),
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.ok(
        "POST",
        &format!("/v1/tasks/{id}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "finding", "text": "x".repeat(16000) })),
    )
    .await;
    let note = t
        .ok(
            "POST",
            &format!("/v1/tasks/{id}/notes"),
            Some(A),
            Some(json!({
                "agent": A, "kind": "finding", "text": "finding: the parser drops CRLF",
            })),
        )
        .await;
    assert_eq!(note["kind"], "finding");
    let (s, _) = t.call("GET", "/v1/tasks/nope", None, None).await;
    assert_eq!(s.as_u16(), 404);
    let (s, _) = t.call("GET", "/v1/tasks/factory-404", None, None).await;
    assert_eq!(s.as_u16(), 404);
}

#[tokio::test]
async fn task_history_shows_the_newest_events_oldest_first() {
    let t = setup().await;
    let id = t.task(A, "factory", "Busy task").await;
    for n in 0..210 {
        t.ok(
            "POST",
            &format!("/v1/tasks/{id}/notes"),
            Some(A),
            Some(json!({ "agent": A, "kind": "note", "text": format!("step {n}") })),
        )
        .await;
    }
    t.patch(A, &id, json!({ "title": "Busy task, renamed" }))
        .await;
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let history = detail["history"].as_array().unwrap();
    assert_eq!(history.len(), crate::store::TASK_HISTORY_LIMIT as usize);
    let seqs: Vec<i64> = history.iter().map(|e| e["seq"].as_i64().unwrap()).collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "ascending");
    assert_eq!(
        history.last().unwrap()["type"],
        "task_updated",
        "newest kept"
    );
    // Cut: the oldest event, task_created, is gone.
    assert_ne!(history[0]["type"], "task_created");
}

fn announce_not_before(t: &T) -> usize {
    t.state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            crate::ops::tasks::announce_not_before,
        )
        .unwrap()
}

#[tokio::test]
async fn a_task_waits_until_its_not_before() {
    let t = setup().await;
    let at = super::start() + TimeDelta::days(2);
    let waiting = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Later", "not_before": super::iso(at) }),
        )
        .await;
    let task = t.get_task(&waiting).await;
    assert_eq!(
        (task["ready"].as_bool(), task["not_before"].as_str()),
        (Some(false), Some(super::iso(at).as_str()))
    );
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["counts"]["ready"], 0);
    assert_eq!(
        t.ok("GET", "/v1/tasks?board=factory&ready=true", None, None)
            .await,
        json!([])
    );
    assert_eq!(announce_not_before(&t), 0, "not yet");

    // Ready as soon as the clock passes it, before the sweeper runs.
    t.advance(TimeDelta::days(2));
    assert_eq!(t.get_task(&waiting).await["ready"], true);
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["counts"]["ready"], 1);

    // The sweeper announces it once with an event by `server` that wakes the coordinator,
    // and leaves the task as it is.
    let since = t.count("SELECT MAX(seq) FROM events");
    let before = t.get_task(&waiting).await;
    assert_eq!(announce_not_before(&t), 1);
    assert_eq!(announce_not_before(&t), 0, "once");
    assert_eq!(t.get_task(&waiting).await, before);
    let page = t
        .ok("GET", &format!("/v1/events?since={since}"), None, None)
        .await;
    assert_eq!(page["events"].as_array().unwrap().len(), 1, "{page}");
    let event = &page["events"][0];
    assert_eq!(
        (
            event["type"].as_str(),
            event["actor"].as_str(),
            event["task"].as_str()
        ),
        (Some("task_updated"), Some("server"), Some(waiting.as_str()))
    );
    assert_eq!(
        event["payload"],
        json!({ "fields": [], "not_before_passed": super::iso(at) })
    );
}

#[tokio::test]
async fn a_new_not_before_is_announced_again_and_closed_tasks_are_not() {
    let t = setup().await;
    let at = super::start() + TimeDelta::hours(1);
    let id = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Twice", "not_before": super::iso(at) }),
        )
        .await;
    t.advance(TimeDelta::hours(2));
    assert_eq!(announce_not_before(&t), 1);

    // Moved later: waits again, and is announced again once that passes.
    let later = super::start() + TimeDelta::hours(5);
    t.patch(A, &id, json!({ "not_before": super::iso(later) }))
        .await;
    assert_eq!(t.get_task(&id).await["ready"], false);
    assert_eq!(announce_not_before(&t), 0);
    t.advance(TimeDelta::hours(4));
    assert_eq!(announce_not_before(&t), 1);

    // A task no longer open becomes due silently.
    let closed = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Closed", "not_before": super::iso(super::start() + TimeDelta::hours(7)) }),
        )
        .await;
    t.exec(&format!(
        "UPDATE tasks SET status = 'blocked' WHERE id = '{closed}'"
    ));
    t.advance(TimeDelta::hours(2));
    let since = t.count("SELECT MAX(seq) FROM events");
    assert_eq!(announce_not_before(&t), 0);
    assert_eq!(t.count("SELECT MAX(seq) FROM events"), since);
}

#[tokio::test]
async fn claim_and_take_refuse_a_task_before_its_not_before() {
    let t = setup().await;
    let at = super::start() + TimeDelta::days(1);
    let id = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Later", "not_before": super::iso(at) }),
        )
        .await;
    let (s, v) = t.claim(A, &id).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("waits until"),
        "{v}"
    );
    assert!(v["next"].as_str().unwrap().contains("not_before"), "{v}");

    t.register(B, Some(REPO), None).await;
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{id}/take"),
            Some(B),
            Some(json!({ "agent": B })),
        )
        .await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert_eq!(t.get_task(&id).await["status"], "open");

    t.advance(TimeDelta::days(1));
    let (s, v) = t.claim(A, &id).await;
    assert!(s.is_success(), "{v}");
}

#[tokio::test]
async fn not_before_is_set_and_cleared_by_update() {
    let t = setup().await;
    let id = t.task(A, "factory", "Hold").await;
    // Sub-millisecond digits are dropped, as the column stores milliseconds.
    let at = super::start() + TimeDelta::days(14);
    let precise = at + TimeDelta::microseconds(250);
    let (s, task) = t
        .patch(
            A,
            &id,
            json!({ "not_before": precise.to_rfc3339_opts(chrono::SecondsFormat::Micros, true) }),
        )
        .await;
    assert!(s.is_success(), "{task}");
    assert_eq!(
        (task["ready"].as_bool(), task["not_before"].as_str()),
        (Some(false), Some(super::iso(at).as_str()))
    );
    assert_eq!(t.get_task(&id).await["not_before"], task["not_before"]);

    // Absent leaves it alone.
    let (_, task) = t.patch(A, &id, json!({ "priority": "p1" })).await;
    assert_eq!(task["not_before"].as_str(), Some(super::iso(at).as_str()));

    // Null clears it; so does a time already passed.
    let (_, task) = t.patch(A, &id, json!({ "not_before": null })).await;
    assert!(
        task.get("not_before").is_none() && task["ready"] == true,
        "{task}"
    );
    t.patch(A, &id, json!({ "not_before": super::iso(at) }))
        .await;
    let past = super::start() - TimeDelta::hours(1);
    let (_, task) = t
        .patch(A, &id, json!({ "not_before": super::iso(past) }))
        .await;
    assert!(task.get("not_before").is_none(), "{task}");

    // Created with a passed time, it does not wait.
    let now = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Now", "not_before": super::iso(past) }),
        )
        .await;
    assert_eq!(t.get_task(&now).await["ready"], true);
}

/// The events recorded for `task`, oldest first, as `(type, payload)`.
async fn events_of(t: &T, task: &str) -> Vec<(String, Value)> {
    let page = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    page["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["task"] == task)
        .map(|e| (e["type"].as_str().unwrap().to_owned(), e["payload"].clone()))
        .collect()
}

#[tokio::test]
async fn a_task_created_with_claim_starts_in_doing_owned_by_its_creator() {
    let t = setup().await;
    let v = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({ "agent": A, "board": "factory", "title": "Mine", "claim": true })),
        )
        .await;
    let id = v["id"].as_str().unwrap().to_owned();
    assert_eq!(
        (&v["status"], &v["owner"], &v["ready"], &v["version"]),
        (&json!("doing"), &json!(A), &json!(false), &json!(1))
    );
    // Never ready, so nothing announces it to a coordinator; created then claimed.
    let ready = t.ok("GET", "/v1/tasks?ready=true", None, None).await;
    assert!(ready.as_array().unwrap().is_empty(), "{ready}");
    let events = events_of(&t, &id).await;
    let types: Vec<&str> = events.iter().map(|(ty, _)| ty.as_str()).collect();
    assert_eq!(types, ["task_created", "task_claimed"]);
    assert_eq!(events[0].1["claimed"], true);
    assert_eq!(events[1].1, json!({ "previous_owner": null }));
    // It is the owner's like any claimed task: B may not move it, A may finish it.
    let (s, _) = t.patch(B, &id, json!({ "status": "review" })).await;
    assert_eq!(s.as_u16(), 403);
    let (s, v) = t.done(A, &id, check(0)).await;
    assert!(s.is_success(), "{v}");
    let stats = t.ok("GET", "/v1/stats?days=1", None, None).await;
    assert_eq!(stats["doing_minutes_median"].as_f64(), Some(0.0));

    // Without claim, nothing changes: open, no owner, ready.
    let plain = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({ "agent": A, "board": "factory", "title": "Plain", "claim": false })),
        )
        .await;
    assert_eq!(
        (&plain["status"], &plain["owner"], &plain["ready"]),
        (&json!("open"), &Value::Null, &json!(true))
    );
}

#[tokio::test]
async fn claim_on_create_is_refused_at_the_doing_limit_and_creates_nothing() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 1).await;
    let first = t.task(A, "factory", "First").await;
    assert!(t.claim(A, &first).await.0.is_success());
    let before = t.count("SELECT COUNT(*) FROM tasks");
    let seq = t.ok("GET", "/healthz", None, None).await["seq"].clone();

    let body = json!({ "agent": A, "board": "factory", "title": "Second", "claim": true });
    let (code, err, v) = t
        .fail("POST", "/v1/tasks", Some(A), Some(body.clone()))
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert!(v["message"].as_str().unwrap().contains(&first), "{v}");
    let next = v["next"].as_str().unwrap();
    assert!(next.contains("park it by what it waits on"), "{v}");
    assert!(next.contains(&first), "{v}");
    // Nothing was written: no task, no event, and the number is not used up.
    assert_eq!(t.count("SELECT COUNT(*) FROM tasks"), before);
    assert_eq!(t.ok("GET", "/healthz", None, None).await["seq"], seq);

    // Once the first is in review, the same request succeeds with the next number.
    assert!(
        t.patch(A, &first, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    let v = t.ok("POST", "/v1/tasks", Some(A), Some(body)).await;
    assert_eq!(
        (&v["id"], &v["status"]),
        (&json!("factory-2"), &json!("doing"))
    );
}

#[tokio::test]
async fn claim_on_create_needs_its_blockers_done_and_no_wait() {
    let t = setup().await;
    t.board("other", &[]).await;
    let blocker = t.task(B, "other", "Elsewhere").await;
    let create = |extra: Value| {
        let mut body = json!({ "agent": A, "board": "factory", "title": "Mine", "claim": true });
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        body
    };
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(create(json!({ "blockers": [blocker] }))),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid_transition"), "{v}");
    assert!(v["message"].as_str().unwrap().contains(&blocker), "{v}");
    assert!(v["next"].as_str().unwrap().contains("without claim"), "{v}");
    let later = super::iso(crate::clock::Clock::now(&t.clock) + TimeDelta::hours(1));
    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(create(json!({ "not_before": later }))),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid_transition"), "{v}");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM tasks WHERE board = 'factory'"),
        0
    );

    // A done blocker, even on another board, does not hold it.
    assert!(t.claim(B, &blocker).await.0.is_success());
    assert!(t.done(B, &blocker, check(0)).await.0.is_success());
    let v = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(create(json!({ "blockers": [blocker] }))),
        )
        .await;
    assert_eq!(
        (&v["status"], &v["blockers"]),
        (&json!("doing"), &json!([blocker]))
    );
}

#[tokio::test]
async fn a_blocker_on_another_board_holds_the_task_until_it_is_done() {
    let t = setup().await;
    t.board("other", &[]).await;
    let blocker = t.task(B, "other", "Elsewhere").await;
    let waiting = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Waits", "blockers": [blocker] }),
        )
        .await;
    let task = t.get_task(&waiting).await;
    assert_eq!(
        (&task["ready"], &task["blockers"]),
        (&json!(false), &json!([blocker]))
    );
    let detail = t
        .ok("GET", &format!("/v1/tasks/{blocker}"), None, None)
        .await;
    assert_eq!(detail["blocks"], json!([waiting]));
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["counts"]["ready"], 0);
    let (s, v) = t.claim(A, &waiting).await;
    assert_eq!(s.as_u16(), 400, "{v}");
    assert!(v["message"].as_str().unwrap().contains(&blocker), "{v}");

    // A task blocked on it waits too, with no reason needed.
    let owned = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Owned", "claim": true }),
        )
        .await;
    let (s, v) = t
        .patch(
            A,
            &owned,
            json!({ "status": "blocked", "blockers": [blocker] }),
        )
        .await;
    assert!(s.is_success(), "{v}");

    assert!(t.claim(B, &blocker).await.0.is_success());
    assert!(t.done(B, &blocker, check(0)).await.0.is_success());
    assert_eq!(t.get_task(&waiting).await["ready"], true);
    let ready = t
        .ok("GET", "/v1/tasks?board=factory&ready=true", None, None)
        .await;
    assert_eq!(ready[0]["id"], json!(waiting));
    // The owner's snapshot says its blocker cleared, though the event is on another board.
    let snap = t
        .ok(
            "GET",
            &format!("/v1/snapshot?agent={A}&kind=alerts"),
            Some(A),
            None,
        )
        .await;
    let text = snap["text"].as_str().unwrap();
    assert!(
        text.contains(&format!("{blocker} done: your blocker is cleared")),
        "{text}"
    );
}

/// PATCHes `task` with `body` as `agent`, through the user token when `user`.
async fn patch_as(t: &T, agent: &str, user: bool, task: &str, mut body: Value) -> (u16, Value) {
    body["agent"] = json!(agent);
    body["version"] = t.get_task(task).await["version"].clone();
    let path = format!("/v1/tasks/{task}");
    let (s, v) = if user {
        let bearer = format!("Bearer {}", t.user_token);
        t.send(
            "PATCH",
            &path,
            &[("authorization", bearer.as_str()), ("x-board-agent", agent)],
            Some(body),
        )
        .await
    } else {
        t.call("PATCH", &path, Some(agent), Some(body)).await
    };
    (s.as_u16(), v)
}

#[tokio::test]
async fn an_owner_hands_a_task_to_the_agent_that_finishes_it() {
    let t = setup().await;
    t.set_parallel_tasks("factory", 2).await;
    let id = task_in(&t, TaskStatus::Doing).await;

    let (s, v) = patch_as(&t, A, false, &id, json!({ "owner": B })).await;
    assert_eq!(
        (s, v["owner"].as_str(), v["status"].as_str()),
        (200, Some(B), Some("doing")),
        "{v}"
    );
    let (kind, payload) = events_of(&t, &id).await.pop().unwrap();
    assert_eq!(kind, "task_updated");
    assert_eq!(
        payload,
        json!({ "fields": ["owner"], "owner": B, "previous_owner": A })
    );

    // The old owner can no longer finish it; the new one can.
    assert_eq!(t.done(A, &id, check(0)).await.0.as_u16(), 403);
    let (s, v) = t.done(B, &id, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["status"].as_str()),
        (200, Some("done")),
        "{v}"
    );

    // Handing over to the owner it already has changes nothing.
    let review = task_in(&t, TaskStatus::Review).await;
    let version = t.get_task(&review).await["version"].clone();
    let (s, v) = patch_as(&t, A, false, &review, json!({ "owner": A })).await;
    assert_eq!((s, &v["version"]), (200, &version), "{v}");

    // A task in doing counts against the new owner's doing limit; review does not.
    let busy = task_in(&t, TaskStatus::Doing).await;
    let (s, v) = patch_as(&t, A, false, &busy, json!({ "owner": B })).await;
    assert_eq!(s, 200, "{v}");
    let second = t.task(A, "factory", "Another job").await;
    assert!(t.claim(A, &second).await.0.is_success());
    let (s, v) = patch_as(&t, A, false, &second, json!({ "owner": B })).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    assert!(v["message"].as_str().unwrap().contains(&busy), "{v}");
    let (s, v) = patch_as(&t, A, false, &review, json!({ "owner": B })).await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(B)), "{v}");

    // Resuming a blocked task can name the agent that will work on it.
    assert_eq!(
        patch_as(&t, A, false, &second, json!({ "status": "review" }))
            .await
            .0,
        200
    );
    let blocked = task_in(&t, TaskStatus::Blocked).await;
    let (s, v) = patch_as(
        &t,
        A,
        false,
        &blocked,
        json!({ "status": "doing", "owner": B }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    assert!(t.done(B, &busy, check(0)).await.0.is_success());
    let (s, v) = patch_as(
        &t,
        A,
        false,
        &blocked,
        json!({ "status": "doing", "owner": B }),
    )
    .await;
    assert_eq!(
        (s, v["owner"].as_str(), v["status"].as_str()),
        (200, Some(B), Some("doing")),
        "{v}"
    );
}

#[tokio::test]
async fn only_the_owner_coordinator_or_user_hand_a_task_over() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 10).await;
    t.register(C, Some(REPO), None).await;
    t.register(U, None, None).await;
    let id = task_in(&t, TaskStatus::Review).await;

    // Another agent may neither give itself A's task nor take it from a live owner.
    let (s, v) = patch_as(&t, B, false, &id, json!({ "owner": B })).await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    assert!(v["message"].as_str().unwrap().contains(A), "{v}");
    assert!(v["next"].as_str().unwrap().contains("task_note"), "{v}");
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{id}/take"),
            Some(B),
            Some(json!({ "agent": B })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    // Before the coordinator is named, C is just another agent.
    assert_eq!(
        patch_as(&t, C, false, &id, json!({ "owner": C })).await.0,
        403
    );
    assert_eq!(t.get_task(&id).await["owner"], A);

    // The board's coordinator takes back a task its child left, keeping its status.
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/factory/coordinator",
        Some(C),
        Some(json!({ "device": "mac", "agent": C })),
    )
    .await;
    let (s, v) = patch_as(&t, C, false, &id, json!({ "owner": C })).await;
    assert_eq!(
        (s, v["owner"].as_str(), v["status"].as_str()),
        (200, Some(C), Some("review")),
        "{v}"
    );
    assert!(t.done(C, &id, check(0)).await.0.is_success());

    // The user may hand any owned task over.
    let doing = task_in(&t, TaskStatus::Doing).await;
    let (s, v) = patch_as(&t, U, true, &doing, json!({ "owner": B })).await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(B)), "{v}");

    // Only to a registered agent, and not for open or closed tasks.
    let (s, v) = patch_as(&t, B, false, &doing, json!({ "owner": "t3:nobody" })).await;
    assert_eq!((s, v["code"].as_str()), (404, Some("not_found")), "{v}");
    let open = task_in(&t, TaskStatus::Open).await;
    let (s, v) = patch_as(&t, C, false, &open, json!({ "owner": B })).await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    assert!(v["next"].as_str().unwrap().contains("task_claim"), "{v}");
    let (s, v) = patch_as(&t, B, false, &open, json!({ "owner": B })).await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    let (s, v) = patch_as(
        &t,
        C,
        false,
        &doing,
        json!({ "status": "open", "owner": C }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    let (s, v) = patch_as(&t, C, false, &id, json!({ "owner": B })).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert_eq!(t.get_task(&doing).await["owner"], B);
}

#[tokio::test]
async fn a_handover_from_a_stale_owner_says_to_take_it_first() {
    let t = setup().await;
    let id = task_in(&t, TaskStatus::Review).await;
    t.advance(stale_after() + TimeDelta::minutes(1));
    t.register(B, Some(REPO), Some("main")).await;
    start_managed_worker(&t, B).await;
    let (s, v) = patch_as(&t, B, false, &id, json!({ "owner": B })).await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    assert!(v["next"].as_str().unwrap().contains("take=true"), "{v}");
}

#[tokio::test]
async fn a_coordinator_takes_an_ended_childs_review_task_by_handle_or_full_id() {
    let t = setup().await;
    let coordinator = "t3:mcp:launch:0123abcd";
    let handle = t.register(coordinator, Some(REPO), None).await["handle"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(handle, coordinator);
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/factory/coordinator",
        Some(coordinator),
        Some(json!({ "device": "mac", "agent": coordinator })),
    )
    .await;
    let by_handle = task_in(&t, TaskStatus::Review).await;
    let by_id = task_in(&t, TaskStatus::Review).await;
    t.ok(
        "POST",
        &format!("/v1/agents/{A}/state"),
        Some(A),
        Some(json!({ "state": "ended" })),
    )
    .await;

    // An unknown handle is named as such, and the task stays with its owner.
    let (s, v) = patch_as(
        &t,
        coordinator,
        false,
        &by_handle,
        json!({ "owner": "t3:ffff" }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (404, Some("not_found")), "{v}");
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("t3:ffff is not registered"),
        "{v}"
    );
    assert_eq!(t.get_task(&by_handle).await["owner"], A);

    for (id, owner) in [(&by_handle, handle.as_str()), (&by_id, coordinator)] {
        // The refusal names the coordinator's step: the handover to itself.
        let (s, v) = t.done(coordinator, id, check(0)).await;
        assert_eq!(s.as_u16(), 403, "{v}");
        assert!(
            v["next"]
                .as_str()
                .unwrap()
                .contains(&format!("task_update {id} owner={coordinator}")),
            "{v}"
        );
        let (s, v) = patch_as(&t, coordinator, false, id, json!({ "owner": owner })).await;
        assert_eq!(
            (s, v["owner"].as_str(), v["status"].as_str()),
            (200, Some(coordinator), Some("review")),
            "{v}"
        );
        // Clients tie a handle they sent to the full id through the detail's handles.
        let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
        assert_eq!(detail["handles"][coordinator], handle.as_str(), "{detail}");
        let (s, v) = t.done(coordinator, id, check(0)).await;
        assert_eq!(
            (s.as_u16(), v["status"].as_str()),
            (200, Some("done")),
            "{v}"
        );
    }
}

#[tokio::test]
async fn a_take_refusal_for_a_live_owner_names_handover_for_coordinator_and_user() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 10).await;
    t.register(C, Some(REPO), None).await;
    t.register(U, None, None).await;
    t.board("other", &[REPO]).await;
    t.ok(
        "PATCH",
        "/v1/boards/other",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/other/coordinator",
        Some(C),
        Some(json!({ "device": "mac", "agent": C })),
    )
    .await;

    let id = task_in(&t, TaskStatus::Review).await;
    let id2 = task_in(&t, TaskStatus::Doing).await;

    // An ordinary peer gets the unchanged ready-list + stand-in hint.
    let (s, v) = take(&t, B, &id).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    let peer_next = v["next"].as_str().unwrap();
    assert!(
        peer_next.contains("pick another task from ready (task_list ready=true)"),
        "{v}"
    );
    assert!(!peer_next.contains("task_update"), "{v}");
    assert!(!peer_next.contains("owner="), "{v}");

    // Coordinator rights on a different board do not change the hint on `factory`.
    let (s, v) = take(&t, C, &id).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    let other_coord_next = v["next"].as_str().unwrap();
    assert!(
        other_coord_next.contains("pick another task from ready (task_list ready=true)"),
        "{v}"
    );
    assert!(!other_coord_next.contains("owner="), "{v}");

    // For `factory`'s live coordinator, the take refusal names the handover step, and it works.
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/factory/coordinator",
        Some(C),
        Some(json!({ "device": "mac", "agent": C })),
    )
    .await;
    let (s, v) = take(&t, C, &id).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    let coord_next = v["next"].as_str().unwrap();
    assert!(
        coord_next.contains(&format!("task_update {id} owner={C}")),
        "{v}"
    );
    assert!(
        coord_next.contains(&format!("board update {id} --owner {C}")),
        "{v}"
    );
    assert!(!coord_next.contains("pick another task from ready"), "{v}");
    let (s, v) = patch_as(&t, C, false, &id, json!({ "owner": C })).await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(C)), "{v}");

    // For the user (`--user` token), the take refusal also names the handover step, and it works.
    let bearer = format!("Bearer {}", t.user_token);
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{id2}/take"),
            &[("authorization", bearer.as_str()), ("x-board-agent", U)],
            Some(json!({ "agent": U })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let user_next = v["next"].as_str().unwrap();
    assert!(
        user_next.contains(&format!("task_update {id2} owner={U}")),
        "{v}"
    );
    assert!(
        user_next.contains(&format!("board update {id2} --owner {U}")),
        "{v}"
    );
    assert!(!user_next.contains("pick another task from ready"), "{v}");
    let (s, v) = patch_as(&t, U, true, &id2, json!({ "owner": U })).await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(U)), "{v}");

    // Once C's coordinator lease expires (while A is still live), C gets the ordinary hint again.
    let id3 = task_in(&t, TaskStatus::Review).await;
    t.advance(TimeDelta::hours(2));
    t.register(A, Some(REPO), Some("main")).await;
    let (s, v) = take(&t, C, &id3).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    let expired_next = v["next"].as_str().unwrap();
    assert!(
        expired_next.contains("pick another task from ready (task_list ready=true)"),
        "{v}"
    );
    assert!(!expired_next.contains("owner="), "{v}");
}

#[tokio::test]
async fn a_handover_needs_an_owned_task_and_a_live_target() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 10).await;
    t.register(U, None, None).await;

    // An unowned task is not handed over through a status change either.
    let open = task_in(&t, TaskStatus::Open).await;
    let (s, v) = patch_as(
        &t,
        U,
        true,
        &open,
        json!({ "status": "blocked", "blocked_reason": "x", "owner": B }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    let task = t.get_task(&open).await;
    assert_eq!(
        (&task["status"], &task["owner"]),
        (&json!("open"), &Value::Null)
    );

    // Naming the current owner while releasing does not keep it.
    let doing = task_in(&t, TaskStatus::Doing).await;
    let (s, v) = patch_as(
        &t,
        A,
        false,
        &doing,
        json!({ "status": "open", "owner": A }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    assert!(
        v["next"].as_str().unwrap().contains("leave owner out"),
        "{v}"
    );
    // Dropping and handing over at once says what the task is moving to.
    let (s, v) = patch_as(
        &t,
        A,
        false,
        &doing,
        json!({ "status": "dropped", "owner": B }),
    )
    .await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("moves to dropped"),
        "{v}"
    );
    // Moving from review to open clears the owner, so naming an owner with it is refused.
    let review = task_in(&t, TaskStatus::Review).await;
    let (s, v) = patch_as(
        &t,
        A,
        false,
        &review,
        json!({ "status": "open", "owner": B }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    assert!(
        v["next"].as_str().unwrap().contains("leave owner out"),
        "{v}"
    );
    // A status change the table refuses is reported as such.
    let done = task_in(&t, TaskStatus::Done).await;
    let (s, v) = patch_as(
        &t,
        A,
        false,
        &done,
        json!({ "status": "review", "owner": B }),
    )
    .await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains("from done it can move to: open"),
        "{v}"
    );

    // A target whose session ended, or that is stale, would never finish it.
    t.register("t3:gone", Some(REPO), None).await;
    t.ok(
        "POST",
        "/v1/agents/t3:gone/state",
        Some("t3:gone"),
        Some(json!({ "state": "ended" })),
    )
    .await;
    let (s, v) = patch_as(&t, A, false, &doing, json!({ "owner": "t3:gone" })).await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    assert!(v["message"].as_str().unwrap().contains("not live"), "{v}");
    assert_eq!(t.get_task(&doing).await["owner"], A);
}

#[tokio::test]
async fn the_previous_owner_is_told_to_stop_and_peers_see_the_handover() {
    let t = setup().await;
    t.register(U, None, None).await;
    let id = task_in(&t, TaskStatus::Doing).await;
    t.ok("GET", &format!("/v1/snapshot?agent={A}"), Some(A), None)
        .await;

    let (s, v) = patch_as(&t, U, true, &id, json!({ "owner": B })).await;
    assert_eq!(s, 200, "{v}");
    let alerts = t
        .ok(
            "GET",
            &format!("/v1/snapshot?agent={A}&kind=alerts"),
            Some(A),
            None,
        )
        .await;
    let text = alerts["text"].as_str().unwrap();
    assert!(text.contains(&format!("{id} was handed to")), "{text}");
    assert!(text.contains("stop work on it"), "{text}");

    let (s, v) = patch_as(&t, B, false, &id, json!({ "owner": A })).await;
    assert_eq!(s, 200, "{v}");
    let full = t
        .ok("GET", &format!("/v1/snapshot?agent={A}"), Some(A), None)
        .await;
    let text = full["text"].as_str().unwrap();
    assert!(text.contains(&format!("handed {id} to {A}")), "{text}");
    // Getting it back is a change to the task, not an order to stop.
    assert!(!text.contains("stop work on it"), "{text}");
}

/// Board counts split the ready work a coordinator may start (`ready_auto`) from the ready
/// tasks that wait on the user.
#[tokio::test]
async fn board_counts_split_ready_auto_work_from_ready_work_for_the_user() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    for (title, auto) in [
        ("Start me", true),
        ("Also start me", true),
        ("Decide", false),
    ] {
        t.task_with(
            A,
            json!({ "board": "factory", "title": title, "auto": auto }),
        )
        .await;
    }
    // Not ready, so counted in neither: an auto task that waits on another, a claimed one,
    // and a pending proposal.
    let gate = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Gate", "auto": false }),
        )
        .await;
    t.task_with(
        A,
        json!({ "board": "factory", "title": "Later", "auto": true, "blockers": [gate] }),
    )
    .await;
    let doing = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Doing", "auto": true }),
        )
        .await;
    assert!(t.claim(A, &doing).await.0.is_success());
    t.task_with(
        A,
        json!({ "board": "factory", "title": "Cache builds",
                "body": "Proposal: cache the builds. Size S." }),
    )
    .await;

    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    let counts = &board["counts"];
    assert_eq!(
        (&counts["ready"], &counts["ready_auto"]),
        (&json!(4), &json!(2)),
        "{board}"
    );
    let listed = t.ok("GET", "/v1/boards", None, None).await;
    assert_eq!(listed[0]["counts"], *counts, "{listed}");
}

/// Regression: a pending proposal was claimed and fixed with no verdict. A proposal is
/// stored not auto on every board, is not ready, and cannot be claimed until accepted.
#[tokio::test]
async fn a_pending_proposal_waits_for_a_verdict_before_it_is_work() {
    let t = T::new();
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.board("factory", &[]).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    let proposal = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Cache builds", "auto": true,
                    "body": "\nProposal: cache the builds. Size S." }),
        )
        .await;
    let work = t.task(A, "factory", "Ordinary work").await;
    let task = t.get_task(&proposal).await;
    assert_eq!(
        (&task["auto"], &task["proposal"], &task["ready"]),
        (&json!(false), &json!(true), &json!(false)),
        "{task}"
    );
    assert_eq!(t.get_task(&work).await["proposal"], false);

    // Not ready: not listed, not counted.
    let ready = t
        .ok("GET", "/v1/tasks?board=factory&ready=true", None, None)
        .await;
    let ids: Vec<&str> = ready
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [work.as_str()]);
    let board = t.ok("GET", "/v1/boards/factory", None, None).await;
    assert_eq!(board["counts"]["ready"], 1, "{board}");
    assert_eq!(board["counts"]["ready_auto"], 1, "{board}");
    // The proposal filter lists it alone, or everything else.
    let only = t
        .ok("GET", "/v1/tasks?board=factory&proposal=true", None, None)
        .await;
    assert_eq!(only.as_array().unwrap().len(), 1);
    assert_eq!(only[0]["id"], proposal.as_str());
    let others = t
        .ok("GET", "/v1/tasks?board=factory&proposal=false", None, None)
        .await;
    assert_eq!(others.as_array().unwrap().len(), 1);
    assert_eq!(others[0]["id"], work.as_str());

    // Claiming it is refused like other work that is not ready yet; the hint keeps the
    // proposer from accepting it itself while naming the exact accept call for a reviewer.
    for claimant in [A, B] {
        let (s, v) = t.claim(claimant, &proposal).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid_transition")),
            "{v}"
        );
        assert!(
            v["message"]
                .as_str()
                .unwrap()
                .contains("proposal not yet accepted"),
            "{v}"
        );
        let next = v["next"].as_str().unwrap();
        assert!(next.contains("pick other ready work"), "{v}");
        assert!(next.contains("did not file it"), "{v}");
        assert!(next.contains("`verdict:` decision note"), "{v}");
        assert!(
            next.contains(&format!("task_update {proposal} auto=true")),
            "{v}"
        );
        assert!(
            next.contains(&format!("board update {proposal} --auto true")),
            "{v}"
        );
    }
    // Nor can it reach doing through blocked.
    let (s, v) = t
        .patch(
            A,
            &proposal,
            json!({ "status": "blocked", "blocked_reason": "parked" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.patch(A, &proposal, json!({ "status": "doing" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains(&format!("task_update {proposal} auto=true")),
        "{v}"
    );
    let (s, v) = t.patch(A, &proposal, json!({ "status": "open" })).await;
    assert!(s.is_success(), "{v}");

    // A non-proposer follows the hint: records a `verdict:` decision note, accepts with
    // `auto=true` (`task_update <id> auto=true` / `board update <id> --auto true`), then
    // claims it.
    t.ok(
        "POST",
        &format!("/v1/tasks/{proposal}/notes"),
        Some(B),
        Some(json!({
            "agent": B,
            "kind": "decision",
            "text": "verdict: accept, size S"
        })),
    )
    .await;
    let (s, v) = t.patch(B, &proposal, json!({ "auto": true })).await;
    assert!(s.is_success(), "{v}");
    let task = t.get_task(&proposal).await;
    assert_eq!(
        (&task["auto"], &task["proposal"], &task["ready"]),
        (&json!(true), &json!(false), &json!(true))
    );
    let (s, claimed) = t.claim(B, &proposal).await;
    assert!(s.is_success(), "{claimed}");
    assert_eq!(
        (&claimed["status"], &claimed["owner"]),
        (&json!("doing"), &json!(B))
    );
}

#[tokio::test]
async fn a_proposal_cannot_be_created_claimed() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let (s, v) = t
        .call(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({ "agent": A, "board": "factory", "title": "Mine",
                         "body": "Proposal: do it myself", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    assert!(v["next"].as_str().unwrap().contains("without claim"), "{v}");
}

#[tokio::test]
async fn task_update_auto_true_on_unaccepted_proposal_requires_non_proposer_verdict_or_user() {
    let t = T::new();
    let c = "t3:ccc";
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.register(c, None, None).await;
    t.board("factory", &[]).await;

    let open_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: open auto guard",
                "body": "Proposal: guard auto=true on open proposals"
            }),
        )
        .await;

    // Non-proposer without any note is refused with an actionable hint.
    let (s, v) = t.patch(B, &open_prop, json!({ "auto": true })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(next.contains("verdict: accept"), "{v}");
    assert!(next.contains("board approved accept"), "{v}");
    assert_eq!(t.get_task(&open_prop).await["auto"], json!(false));

    // Proposer cannot accept their own proposal even before any verdict note.
    let (s, v) = t.patch(A, &open_prop, json!({ "auto": true })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("proposer"), "{v}");
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains("board approved accept"),
        "{v}"
    );
    assert_eq!(t.get_task(&open_prop).await["auto"], json!(false));

    // Plain notes, findings, non-accept verdicts, and proposer self-verdicts do not satisfy
    // the non-proposer `verdict:` accept decision note requirement.
    for (author, kind, text) in [
        (B, "note", "verdict: accept"),
        (B, "finding", "verdict: accept"),
        (B, "decision", "verdict: decline — cannot accept"),
        (B, "decision", "verdict: tentative decline"),
        (B, "decision", "verdict: merge factory-1"),
        (B, "decision", "looks good, verdict: accept"),
        (A, "decision", "verdict: accept"),
    ] {
        t.ok(
            "POST",
            &format!("/v1/tasks/{open_prop}/notes"),
            Some(author),
            Some(json!({ "agent": author, "kind": kind, "text": text })),
        )
        .await;
        let (s, v) = t.patch(B, &open_prop, json!({ "auto": true })).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid_transition")),
            "note ({author}, {kind}, {text:?}) must not unlock auto=true: {v}"
        );
    }

    // Once a non-proposer records a case-insensitive `verdict:` accept decision note,
    // the proposer is STILL refused from flipping auto=true.
    t.ok(
        "POST",
        &format!("/v1/tasks/{open_prop}/notes"),
        Some(B),
        Some(json!({
            "agent": B,
            "kind": "decision",
            "text": "  Verdict: ACCEPT — looks solid"
        })),
    )
    .await;
    let (s, v) = t.patch(A, &open_prop, json!({ "auto": true })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "proposer must stay refused even after another agent recorded verdict: accept: {v}"
    );
    assert_eq!(t.get_task(&open_prop).await["auto"], json!(false));

    // A non-proposer (here C, or B) can now flip auto=true.
    let (s, v) = t.patch(c, &open_prop, json!({ "auto": true })).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(t.get_task(&open_prop).await["auto"], json!(true));
    assert_eq!(t.get_task(&open_prop).await["proposal"], json!(false));

    // Blocked unaccepted proposal is also guarded, including combined status=doing + auto=true.
    let blocked_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: blocked auto guard",
                "body": "Proposal: guard auto=true when blocked"
            }),
        )
        .await;
    let (s, v) = t
        .patch(
            A,
            &blocked_prop,
            json!({ "status": "blocked", "blocked_reason": "waiting on context" }),
        )
        .await;
    assert!(s.is_success(), "{v}");

    for payload in [
        json!({ "auto": true }),
        json!({ "status": "doing", "auto": true }),
        json!({ "status": "open", "auto": true }),
    ] {
        let (s, v) = t.patch(B, &blocked_prop, payload.clone()).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid_transition")),
            "blocked proposal {payload} without verdict must be refused: {v}"
        );
    }
    let (s, v) = t.patch(A, &blocked_prop, json!({ "auto": true })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );

    t.ok(
        "POST",
        &format!("/v1/tasks/{blocked_prop}/notes"),
        Some(B),
        Some(json!({
            "agent": B,
            "kind": "decision",
            "text": "verdict: accept, size S"
        })),
    )
    .await;
    let (s, v) = t.patch(A, &blocked_prop, json!({ "auto": true })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    let (s, v) = t.patch(B, &blocked_prop, json!({ "auto": true })).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(t.get_task(&blocked_prop).await["auto"], json!(true));

    // User (`by_user`) can flip both open and blocked unaccepted proposals without a note.
    for make_blocked in [false, true] {
        let user_prop = t
            .task_with(
                A,
                json!({
                    "board": "factory",
                    "title": "Proposal: user override",
                    "body": "Proposal: user flips auto=true directly"
                }),
            )
            .await;
        if make_blocked {
            let (s, v) = t
                .patch(
                    A,
                    &user_prop,
                    json!({ "status": "blocked", "blocked_reason": "paused" }),
                )
                .await;
            assert!(s.is_success(), "{v}");
        }
        let version = t.get_task(&user_prop).await["version"].clone();
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/tasks/{user_prop}"),
                Some(json!({ "version": version, "auto": true })),
            )
            .await;
        assert!(s.is_success(), "by_user (blocked={make_blocked}): {v}");
        assert_eq!(t.get_task(&user_prop).await["auto"], json!(true));
    }

    // Ordinary non-proposal tasks remain unaffected even for the creator.
    let ordinary = t.task(A, "factory", "Ordinary task").await;
    let (s, v) = t.patch(A, &ordinary, json!({ "auto": true })).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(t.get_task(&ordinary).await["auto"], json!(true));
}

#[test]
fn verdict_accept_note_matching_handles_case_boundaries_and_utf8() {
    use crate::ops::tasks::is_verdict_accept_note;

    for valid in [
        "verdict: accept",
        "Verdict: Accept",
        "VERDICT: ACCEPT — looks good",
        "  verdict:   accept, size S",
        "verdict:accept (p2)",
        "verdict: accept\ncut: a -> factory-9",
        "verdict: accepted",
        "verdict: accepted.",
    ] {
        assert!(
            is_verdict_accept_note(valid),
            "expected match for {valid:?}"
        );
    }
    for invalid in [
        "",
        "verdict:",
        "verdict: decline",
        "verdict: decline — cannot accept",
        "verdict: tentative accept",
        "verdict: acceptable",
        "verdict: merge factory-1",
        "decision: verdict: accept",
        "looks good, verdict: accept",
        "🎉 verdict: accept",
        "提案: accept",
    ] {
        assert!(
            !is_verdict_accept_note(invalid),
            "expected non-match for {invalid:?}"
        );
    }
}

#[tokio::test]
async fn task_update_stripping_proposal_prefix_on_unaccepted_proposal_requires_user_or_accept() {
    let t = T::new();
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.board("factory", &[]).await;

    let open_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: guard proposal gate",
                "body": "Proposal: keep the proposal gate intact"
            }),
        )
        .await;

    // With typed `is_proposal`, editing `body` or `title` without `Proposal:` never strips
    // the proposal gate: non-user callers can refine prose, and the task stays an unaccepted
    // proposal (`is_proposal=true, proposal=true, auto=false`, still unclaimable).
    for (caller, edited_body) in [
        (A, "Keep the proposal gate intact"),
        (A, "Problem: refined scope without prefix"),
        (B, "Reviewer-clarified wording"),
    ] {
        let (s, v) = t
            .patch(caller, &open_prop, json!({ "body": edited_body }))
            .await;
        assert!(
            s.is_success(),
            "caller={caller} body={edited_body:?} -> {v}"
        );
        assert_eq!(v["body"], json!(edited_body));
        assert_eq!(v["is_proposal"], json!(true));
        assert_eq!(v["proposal"], json!(true));
        assert_eq!(v["auto"], json!(false));
        assert_eq!(v["ready"], json!(false));
    }

    // Proposer A cannot clear `proposal: false` on their own unaccepted proposal (`403 forbidden`),
    // and non-proposer B cannot clear `proposal: false` without a `verdict: accept` decision note
    // (`400 invalid_transition`).
    let (s, v) = t.patch(A, &open_prop, json!({ "proposal": false })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "proposer A -> {v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(next.contains("verdict:"), "{v}");
    assert!(next.contains("board approved accept"), "{v}");

    let (s, v) = t.patch(B, &open_prop, json!({ "proposal": false })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "non-proposer B without verdict -> {v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(next.contains("verdict: accept"), "{v}");
    assert!(next.contains("board approved accept"), "{v}");
    let unchanged = t.get_task(&open_prop).await;
    assert_eq!(unchanged["is_proposal"], json!(true));
    assert_eq!(unchanged["proposal"], json!(true));

    // Flipping `auto: true` (with or without `body` / `proposal`) is still guarded by
    // check_proposal_auto_accept: refused without a non-proposer verdict note, refused for the
    // proposer, and allowed once a non-proposer records `verdict: accept`.
    let (s, v) = t
        .patch(
            B,
            &open_prop,
            json!({ "auto": true, "body": "Accepted without verdict" }),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{open_prop}/notes"),
        Some(B),
        Some(json!({ "agent": B, "kind": "decision", "text": "verdict: accept, size S" })),
    )
    .await;
    let (s, v) = t
        .patch(
            A,
            &open_prop,
            json!({ "auto": true, "body": "Proposer self-accept strip" }),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    let (s, v) = t
        .patch(
            B,
            &open_prop,
            json!({ "auto": true, "body": "Accepted scope without prefix" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["auto"], json!(true));
    assert_eq!(v["proposal"], json!(false));
    assert_eq!(v["is_proposal"], json!(true));
    assert_eq!(v["body"], json!("Accepted scope without prefix"));

    // Already-accepted proposals (`auto=true`, `is_proposal=true`) may be edited freely by
    // non-user callers.
    let accepted_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: already accepted",
                "body": "Proposal: ready after accept"
            }),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{accepted_prop}/notes"),
        Some(B),
        Some(json!({ "agent": B, "kind": "decision", "text": "verdict: accept" })),
    )
    .await;
    let (s, v) = t.patch(B, &accepted_prop, json!({ "auto": true })).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t
        .patch(A, &accepted_prop, json!({ "body": "Ready after accept" }))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["body"], json!("Ready after accept"));

    // Blocked unaccepted proposals are also protected against non-user `proposal: false` and
    // against moving into `doing` even when `body` is edited.
    let blocked_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: blocked gate",
                "body": "Proposal: waiting while blocked"
            }),
        )
        .await;
    let (s, v) = t
        .patch(
            A,
            &blocked_prop,
            json!({ "status": "blocked", "blocked_reason": "waiting on context" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t
        .patch(A, &blocked_prop, json!({ "proposal": false }))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "blocked proposal clear must be refused: {v}"
    );
    let (s, v) = t
        .patch(
            A,
            &blocked_prop,
            json!({ "status": "doing", "body": "Stripped and started" }),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "blocked unaccepted proposal cannot move to doing even when body edited: {v}"
    );
    let (s, v) = t
        .patch(
            A,
            &blocked_prop,
            json!({ "body": "Updated while blocked without prefix" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["is_proposal"], json!(true));

    // User (`by_user`) may clear `proposal: false` on both open and blocked unaccepted proposals.
    for make_blocked in [false, true] {
        let user_prop = t
            .task_with(
                A,
                json!({
                    "board": "factory",
                    "title": "Proposal: user clears flag",
                    "body": "Proposal: user turns this into a plain task"
                }),
            )
            .await;
        if make_blocked {
            let (s, v) = t
                .patch(
                    A,
                    &user_prop,
                    json!({ "status": "blocked", "blocked_reason": "paused" }),
                )
                .await;
            assert!(s.is_success(), "{v}");
        }
        let version = t.get_task(&user_prop).await["version"].clone();
        let (s, v) = t
            .as_user(
                "PATCH",
                &format!("/v1/tasks/{user_prop}"),
                Some(json!({
                    "version": version,
                    "proposal": false,
                    "body": "Plain task edited by user"
                })),
            )
            .await;
        assert!(s.is_success(), "by_user (blocked={make_blocked}): {v}");
        assert_eq!(v["body"], json!("Plain task edited by user"));
        assert_eq!(v["proposal"], json!(false));
        assert_eq!(v["is_proposal"], json!(false));
        assert_eq!(v["ready"], json!(!make_blocked));
    }

    // Feedback items whose body starts with `Proposal:` are not unaccepted proposals and
    // remain editable without `Proposal:`.
    let fb = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({
                "about": "board",
                "text": "Proposal: reporter text that happens to start with Proposal:"
            })),
        )
        .await;
    let fb_id = fb["task"]["id"].as_str().unwrap().to_owned();
    let (s, fb_patched) = t
        .patch(
            A,
            &fb_id,
            json!({ "auto": false, "body": "Clarified reporter text" }),
        )
        .await;
    assert!(s.is_success(), "{fb_patched}");
    assert_eq!(fb_patched["body"], json!("Clarified reporter text"));
}

#[tokio::test]
async fn the_task_list_narrows_to_a_parents_children_with_their_statuses() {
    let t = setup().await;
    t.set_parallel_tasks("factory", 2).await;
    t.board("other", &[]).await;
    let parent = t.task(A, "factory", "Umbrella").await;
    let child = |title: &'static str, priority: &'static str| json!({ "board": "factory", "title": title, "parent": parent, "priority": priority });
    let first = t.task_with(A, child("First child", "p2")).await;
    let second = t.task_with(A, child("Second child", "p1")).await;
    let third = t.task_with(A, child("Third child", "p2")).await;
    // A grandchild is not a direct child; a task elsewhere is no child at all.
    let grandchild = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Grandchild", "parent": first }),
        )
        .await;
    t.task(A, "factory", "Unrelated").await;
    assert!(t.claim(A, &second).await.0.is_success());
    assert!(t.claim(B, &third).await.0.is_success());
    assert!(t.done(B, &third, check(0)).await.0.is_success());

    let ids = |v: &Value| -> Vec<String> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|t| t["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let path = format!("/v1/tasks?parent={parent}");
    let all = t.ok("GET", &path, None, None).await;
    // List order: priority, then number.
    assert_eq!(ids(&all), [second.as_str(), first.as_str(), third.as_str()]);
    // The filter combines with the others.
    let open = t
        .ok("GET", &format!("{path}&status=open"), None, None)
        .await;
    assert_eq!(ids(&open), [first.as_str()]);
    let ready = t.ok("GET", &format!("{path}&ready=true"), None, None).await;
    assert_eq!(ids(&ready), [first.as_str()]);
    let mine = t
        .ok("GET", &format!("{path}&mine=true"), Some(A), None)
        .await;
    assert_eq!(ids(&mine), [second.as_str()]);
    let owned = t.ok("GET", &format!("{path}&owner={B}"), None, None).await;
    assert_eq!(ids(&owned), [third.as_str()]);
    let here = t
        .ok("GET", &format!("{path}&board=factory"), None, None)
        .await;
    assert_eq!(ids(&here).len(), 3);
    let elsewhere = t
        .ok("GET", &format!("{path}&board=other"), None, None)
        .await;
    assert_eq!(ids(&elsewhere), Vec::<String>::new());
    let grand = t
        .ok("GET", &format!("/v1/tasks?parent={first}"), None, None)
        .await;
    assert_eq!(ids(&grand), [grandchild.as_str()]);
    // A task without children, or one that does not exist, has an empty list.
    let none = t
        .ok("GET", &format!("/v1/tasks?parent={grandchild}"), None, None)
        .await;
    assert_eq!(ids(&none), Vec::<String>::new());
    let none = t
        .ok("GET", "/v1/tasks?parent=factory-999", None, None)
        .await;
    assert_eq!(ids(&none), Vec::<String>::new());
    let (s, v) = t
        .call("GET", "/v1/tasks?parent=not%20an%20id", None, None)
        .await;
    assert_eq!(s.as_u16(), 400, "{v}");

    // Every task read counts children, whatever their status; none is left out.
    let listed = t.ok("GET", "/v1/tasks?board=factory", None, None).await;
    let count = |id: &str| {
        listed
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["id"] == id)
            .unwrap()
            .get("child_count")
            .cloned()
    };
    assert_eq!(count(&parent), Some(json!(3)));
    assert_eq!(count(&first), Some(json!(1)));
    assert_eq!(count(&second), None);

    // The detail lists the children by number, with their titles and statuses.
    let detail = t
        .ok("GET", &format!("/v1/tasks/{parent}"), None, None)
        .await;
    assert_eq!(detail["task"]["child_count"], 3);
    assert_eq!(detail["children"], json!([first, second, third]));
    assert_eq!(
        detail["child_tasks"],
        json!([
            { "id": first, "title": "First child", "status": "open", "ready": true,
              "owner": null, "owner_stale": false },
            { "id": second, "title": "Second child", "status": "doing", "ready": false,
              "owner": A, "owner_stale": false },
            { "id": third, "title": "Third child", "status": "done", "ready": false,
              "owner": B, "owner_stale": false },
        ])
    );
    let leaf = t
        .ok("GET", &format!("/v1/tasks/{second}"), None, None)
        .await;
    assert_eq!(leaf["children"], json!([]));
    assert!(leaf.get("child_tasks").is_none(), "{leaf}");
    assert!(leaf["task"].get("child_count").is_none(), "{leaf}");
}

#[tokio::test]
async fn a_parent_on_another_board_is_refused_with_the_alternatives() {
    let t = setup().await;
    t.board("other", &[]).await;
    let elsewhere = t.task(A, "other", "Elsewhere").await;
    let (s, v) = t
        .call(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({ "agent": A, "board": "factory", "title": "Child",
                         "parent": elsewhere })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains(&format!(
            "parent {elsewhere} belongs to board other, not factory"
        )) && next.contains(
            "name it in the body, or make that task wait for this one by adding this one to its blockers"
        ),
        "{v}"
    );
}

#[tokio::test]
async fn the_owner_closes_its_blocked_task_while_another_is_in_doing() {
    // The default limit: one task in doing.
    let t = setup().await;
    let blocked = task_in(&t, TaskStatus::Blocked).await;
    let busy = task_in(&t, TaskStatus::Doing).await;
    assert_eq!(t.get_task(&blocked).await["blocked_reason"], "waiting");

    // Neither another agent nor the board's coordinator closes A's blocked task.
    t.register(C, Some(REPO), None).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/factory/coordinator",
        Some(C),
        Some(json!({ "device": "mac", "agent": C })),
    )
    .await;
    for other in [B, C] {
        let (s, v) = t.done(other, &blocked, check(0)).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (403, Some("forbidden")),
            "{other}: {v}"
        );
    }
    assert_eq!(t.get_task(&blocked).await["status"], "blocked");

    let (s, v) = t.done(A, &blocked, json!([])).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("evidence_required")),
        "{v}"
    );
    let (s, v) = t.done(A, &blocked, check(0)).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(A)),
        "{v}"
    );
    assert_eq!(v["blocked_reason"], Value::Null, "{v}");
    assert_eq!(t.get_task(&busy).await["status"], "doing");
    // Done again says it is closed and how to reopen it, not to claim it.
    let (s, v) = t.done(A, &blocked, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains(&format!("task_update {blocked} status=open")),
        "{v}"
    );

    // A blocked task closes only once what it still names as its wait is settled.
    assert!(t.done(A, &busy, check(0)).await.0.is_success());
    let asked = task_in(&t, TaskStatus::Blocked).await;
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": asked, "kind": "decision",
                "question": "Ship it?", "options": ["yes", "no"],
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, v) = t.done(A, &asked, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains(&format!("ask_withdraw {ask}"))
            && next.contains(&format!("board withdraw {ask}")),
        "{v}"
    );
    t.ok(
        "POST",
        &format!("/v1/asks/{ask}/withdraw"),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let (s, v) = t.done(A, &asked, check(0)).await;
    assert!(s.is_success(), "{v}");

    let waits = task_in(&t, TaskStatus::Blocked).await;
    let blocker = t.task(A, "factory", "Still open").await;
    let (s, v) = t.patch(A, &waits, json!({ "blockers": [blocker] })).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.done(A, &waits, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&blocker), "{v}");
    let (s, v) = t.patch(A, &waits, json!({ "blockers": [] })).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.done(A, &waits, check(0)).await;
    assert!(s.is_success(), "{v}");

    // Nobody's blocked task still waits on its open blocker; once done, done claims & closes it.
    let first = t.task(A, "factory", "First").await;
    let unowned = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Unowned", "blockers": [first] }),
        )
        .await;
    let (s, v) = t.patch(A, &unowned, json!({ "status": "blocked" })).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.done(A, &unowned, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&first), "{v}");
    assert!(t.done(A, &first, check(0)).await.0.is_success());
    let (s, v) = t.done(A, &unowned, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["status"].as_str(), v["owner"].as_str()),
        (200, Some("done"), Some(A)),
        "{v}"
    );
}

#[tokio::test]
async fn a_parked_task_moves_between_review_and_blocked() {
    let t = setup().await;
    let id = task_in(&t, TaskStatus::Review).await;
    // A reason or an unfinished blocker is still required.
    let (s, v) = t.patch(A, &id, json!({ "status": "blocked" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    let (s, v) = t
        .patch(
            A,
            &id,
            json!({ "status": "blocked", "blocked_reason": "waits on the user's merge" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (
            v["status"].as_str(),
            v["owner"].as_str(),
            v["blocked_reason"].as_str()
        ),
        (Some("blocked"), Some(A), Some("waits on the user's merge")),
        "{v}"
    );
    // It parks in review again without going through doing; the reason goes with blocked.
    let (s, v) = t
        .patch(
            A,
            &id,
            json!({ "status": "review", "blocked_reason": "still waiting" }),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    let (s, v) = t.patch(A, &id, json!({ "status": "review" })).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("review"), Some(A)),
        "{v}"
    );
    assert_eq!(v["blocked_reason"], Value::Null, "{v}");

    // A blocker alone also parks it in blocked.
    let blocker = t.task(A, "factory", "Deploy it").await;
    let (s, v) = t
        .patch(
            A,
            &id,
            json!({ "status": "blocked", "blockers": [blocker] }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(v["status"], "blocked", "{v}");

    // Another agent may not move A's parked task.
    let (s, v) = t.patch(B, &id, json!({ "status": "review" })).await;
    assert_eq!(s.as_u16(), 403, "{v}");

    // A move between review and blocked is no reopen in the stats.
    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(stats["boards"][0]["reopened_after_review"], 0, "{stats}");

    // Nobody's blocked task, such as an unaccepted proposal, does not wait in review: it
    // would have no owner to finish it, and would skip the proposal gate on doing.
    for body in ["Unowned", "Proposal: cache the builds. Size S."] {
        let unowned = t
            .task_with(
                A,
                json!({ "board": "factory", "title": "Unowned", "body": body, "auto": false }),
            )
            .await;
        let (s, v) = t
            .patch(
                B,
                &unowned,
                json!({ "status": "blocked", "blocked_reason": "waiting" }),
            )
            .await;
        assert!(s.is_success(), "{v}");
        assert_eq!(v["owner"], Value::Null, "{v}");
        let (s, v) = t.patch(B, &unowned, json!({ "status": "review" })).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid_transition")),
            "{v}"
        );
        assert!(
            v["next"]
                .as_str()
                .unwrap()
                .contains(&format!("task_update {unowned} status=doing")),
            "{v}"
        );
        assert_eq!(t.get_task(&unowned).await["status"], "blocked");
    }
}

#[tokio::test]
async fn a_claim_held_by_an_open_ask_names_how_to_end_it() {
    let t = setup().await;
    let id = task_in(&t, TaskStatus::Doing).await;
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": id, "kind": "decision", "question": "Which one?",
                "options": ["this", "that"],
            })),
        )
        .await;
    let ask = ask["id"].as_i64().unwrap();
    let (s, v) = t.patch(A, &id, json!({ "status": "review" })).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.claim(A, &id).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains(&format!("ask #{ask}"))
            && next.contains(&format!("ask_withdraw {ask}; CLI: board withdraw {ask}")),
        "{v}"
    );
}

// A delegation chain: GRANDPARENT delegated PARENT, which delegated CHILD.
const GRANDPARENT: &str = "t3:grand";
const PARENT: &str = "t3:thread:delegated-task:g1-p1";
const CHILD: &str = "t3:thread:delegated-task:p1-c1";
const STAND_IN: &str = "the task's creator may take, move or close it once the owner's \
     session has ended, the agents that delegated its owner once it is idle or ended, and an \
     interactive agent may release, move, hand over or take it once the owner is idle or ended";

/// Registers an active `origin = managed`, `kind = worker` run for `agent`, so tests can
/// verify guards that restrict daemon-dispatched managed workers while interactive callers
/// recover idle/ended owners directly.
async fn start_managed_worker(t: &T, agent: &str) {
    t.ok(
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "kind": "worker",
            "origin": "managed",
            "device": "mac",
            "runner": "t3",
            "agent_id": agent,
            "state": "running",
            "lease_ttl_secs": 3600,
        })),
    )
    .await;
}

/// Registers `agent` as a T3 thread that `parent` delegated, as the hooks do.
async fn register_delegated(t: &T, agent: &str, parent: &str) {
    t.ok(
        "POST",
        "/v1/agents",
        Some(agent),
        Some(json!({
            "id": agent, "runtime": "claude", "device": "mac", "repo": REPO, "branch": "main",
            "native_ids": {"t3_thread": &agent[3..], "t3_parent": &parent[3..]},
        })),
    )
    .await;
}

async fn end_session(t: &T, agent: &str) {
    t.ok(
        "POST",
        &format!("/v1/agents/{agent}/state"),
        Some(agent),
        Some(json!({ "state": "ended" })),
    )
    .await;
}

async fn take(t: &T, agent: &str, task: &str) -> (u16, Value) {
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{task}/take"),
            Some(agent),
            Some(json!({ "agent": agent })),
        )
        .await;
    (s.as_u16(), v)
}

/// A task A created, that CHILD claimed and parked in review.
async fn childs_task(t: &T) -> String {
    let id = t.task(A, "factory", "Delegated work").await;
    assert!(t.claim(CHILD, &id).await.0.is_success());
    let (s, v) = t.patch(CHILD, &id, json!({ "status": "review" })).await;
    assert!(s.is_success(), "{v}");
    id
}

async fn delegation(t: &T) {
    t.register(GRANDPARENT, Some(REPO), Some("main")).await;
    register_delegated(t, PARENT, GRANDPARENT).await;
    register_delegated(t, CHILD, PARENT).await;
}

#[tokio::test]
async fn the_creator_or_a_delegating_parent_takes_an_ended_childs_task_at_once() {
    let t = setup().await;
    t.set_parallel_tasks("factory", 4).await;
    delegation(&t).await;
    let ids = [
        childs_task(&t).await,
        childs_task(&t).await,
        childs_task(&t).await,
    ];

    // While the child runs, nobody takes its task, its parents and the creator included.
    for agent in [PARENT, GRANDPARENT, A, B] {
        let (s, v) = take(&t, agent, &ids[0]).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (409, Some("claim_refused")),
            "{agent}: {v}"
        );
        assert!(v["next"].as_str().unwrap().contains(STAND_IN), "{v}");
    }

    end_session(&t, CHILD).await;
    assert_eq!(
        t.get_task(&ids[0]).await["owner_stale"],
        false,
        "an owner whose session just ended is not stale"
    );
    // An unrelated managed worker still waits until the owner is stale.
    start_managed_worker(&t, B).await;
    let (s, v) = take(&t, B, &ids[0]).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    // A plain claim by the parent names the take, and is not counted as refused.
    let (s, v) = t.claim(PARENT, &ids[0]).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["next"].as_str().unwrap().contains("take=true"), "{v}");

    // The parent, the agent that delegated the parent, and the creator take at once.
    for (agent, id) in [(PARENT, &ids[0]), (GRANDPARENT, &ids[1]), (A, &ids[2])] {
        let (s, v) = take(&t, agent, id).await;
        assert_eq!(
            (s, v["owner"].as_str(), v["status"].as_str()),
            (200, Some(agent), Some("doing")),
            "{agent}: {v}"
        );
    }
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM events WHERE type = 'task_taken' \
             AND json_extract(payload, '$.from') = '{CHILD}' \
             AND json_extract(payload, '$.stand_in') = 1"
        )),
        3
    );
    // None of them was stale, nor a refused claim; B's refused take is not a claim either.
    let stats = t.ok("GET", "/v1/stats", None, None).await;
    assert_eq!(
        (
            stats["tasks_taken_stale"].as_u64(),
            stats["claims_refused"].as_u64()
        ),
        (Some(0), Some(0)),
        "{stats}"
    );
}

#[tokio::test]
async fn a_delegating_parent_closes_moves_or_hands_back_an_ended_childs_task() {
    let t = setup().await;
    t.set_parallel_tasks("factory", 4).await;
    delegation(&t).await;
    // The parent works on its own task meanwhile, so taking a task into doing hits its
    // doing limit; closing, moving and handing over do not need the take.
    let own = t.task(PARENT, "factory", "Parent's own work").await;
    assert!(t.claim(PARENT, &own).await.0.is_success());
    let [closed, moved, handed, revived] = [
        childs_task(&t).await,
        childs_task(&t).await,
        childs_task(&t).await,
        childs_task(&t).await,
    ];
    end_session(&t, CHILD).await;

    // An unrelated managed worker is refused on every route, with a hint naming who may act.
    // Nobody runs this board, so for the task in review that is the one-step close.
    start_managed_worker(&t, B).await;
    let (s, v) = t.done(B, &closed, check(0)).await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    let one_step = format!("task_done {closed} take=true");
    assert!(v["next"].as_str().unwrap().contains(&one_step), "{v}");
    // A managed worker on the board's repositories drops it only with a reason, and one
    // elsewhere not at all.
    let (s, v) = patch_as(&t, B, false, &moved, json!({ "status": "dropped" })).await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    assert!(v["next"].as_str().unwrap().contains("reason=<why>"), "{v}");
    let far = "claude:far";
    t.register(far, Some("github.com/example/other"), Some("main"))
        .await;
    start_managed_worker(&t, far).await;
    let (s, v) = patch_as(&t, far, false, &moved, json!({ "status": "dropped" })).await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    assert!(v["next"].as_str().unwrap().contains(STAND_IN), "{v}");
    let (s, v) = patch_as(&t, B, false, &handed, json!({ "owner": B })).await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    assert!(v["next"].as_str().unwrap().contains(STAND_IN), "{v}");

    let (s, v) = take(&t, PARENT, &closed).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    let (s, v) = t.done(PARENT, &closed, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["status"].as_str()),
        (200, Some("done")),
        "{v}"
    );
    let (s, v) = patch_as(
        &t,
        PARENT,
        false,
        &moved,
        json!({ "status": "blocked", "blocked_reason": "waits on the deploy" }),
    )
    .await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("blocked"), Some(CHILD)),
        "{v}"
    );
    let (s, v) = patch_as(&t, PARENT, false, &handed, json!({ "owner": PARENT })).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("review"), Some(PARENT)),
        "{v}"
    );

    // A child that acts again runs again, and its task is its own once more.
    register_delegated(&t, CHILD, PARENT).await;
    let (s, v) = t.done(PARENT, &revived, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    let (s, v) = take(&t, PARENT, &revived).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
}

async fn release(t: &T, agent: &str, task: &str) -> (u16, Value) {
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{task}/release"),
            Some(agent),
            Some(json!({ "agent": agent })),
        )
        .await;
    (s.as_u16(), v)
}

#[tokio::test]
async fn the_creator_releases_hands_over_or_closes_an_ended_owners_task() {
    let t = setup().await;
    delegation(&t).await;
    let [released, handed, closed] = [
        childs_task(&t).await,
        childs_task(&t).await,
        childs_task(&t).await,
    ];
    // A feedback item's creator is only its reporter: it does not stand in.
    let item = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({ "about": "board", "text": "the snapshot hangs" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(t.claim(CHILD, &item).await.0.is_success());
    assert_eq!(t.get_task(&item).await["created_by"], A);

    // While the child runs, the creator is refused like anyone else.
    let (s, v) = release(&t, A, &released).await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("its session is running"),
        "{v}"
    );
    assert!(v["next"].as_str().unwrap().contains(STAND_IN), "{v}");

    end_session(&t, CHILD).await;
    let (s, v) = release(&t, A, &released).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("open"), None),
        "{v}"
    );
    let (s, v) = patch_as(&t, A, false, &handed, json!({ "owner": B })).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("review"), Some(B)),
        "{v}"
    );
    let (s, v) = t.done(A, &closed, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["status"].as_str()),
        (200, Some("done")),
        "{v}"
    );

    // A feedback item's reporter (as a managed worker) does not get creator stand-in.
    start_managed_worker(&t, A).await;
    let (s, v) = take(&t, A, &item).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    let (s, v) = t.done(A, &item, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    // The refusal says the session ended, and why that is not enough.
    let message = v["message"].as_str().unwrap();
    assert!(message.contains("its session has ended"), "{v}");
    assert!(!message.contains("while its session runs"), "{v}");
    // The parent that delegated its owner still stands in.
    let (s, v) = take(&t, PARENT, &item).await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(PARENT)), "{v}");
}

#[tokio::test]
async fn nobody_stands_in_while_the_owner_may_come_back() {
    let t = setup().await;
    t.set_parallel_tasks("factory", 4).await;
    delegation(&t).await;
    let grandchild = "t3:thread:delegated-task:c1-g1";
    let [delegating, limited] = [childs_task(&t).await, childs_task(&t).await];

    // The ended child's own delegate still works: its task waits for it.
    register_delegated(&t, grandchild, CHILD).await;
    end_session(&t, CHILD).await;
    let (s, v) = take(&t, PARENT, &delegating).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    end_session(&t, grandchild).await;
    let (s, v) = take(&t, PARENT, &delegating).await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(PARENT)), "{v}");

    // A session that ended waiting for a usage-limit reset comes back after it.
    register_delegated(&t, CHILD, PARENT).await;
    let reset = t.state.now() + TimeDelta::hours(6);
    t.ok(
        "POST",
        &format!("/v1/agents/{CHILD}/state"),
        Some(CHILD),
        Some(json!({ "state": "paused", "paused_until": reset.to_rfc3339() })),
    )
    .await;
    end_session(&t, CHILD).await;
    let (s, v) = take(&t, A, &limited).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    let (s, v) = t.done(A, &limited, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    t.advance(TimeDelta::hours(7));
    assert_eq!(t.get_task(&limited).await["owner_stale"], false);
    let (s, v) = take(&t, A, &limited).await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(A)), "{v}");
}

async fn idle_session(t: &T, agent: &str) {
    t.ok(
        "POST",
        &format!("/v1/agents/{agent}/state"),
        Some(agent),
        Some(json!({ "state": "idle" })),
    )
    .await;
}

#[tokio::test]
async fn a_delegating_parent_acts_for_an_idle_childs_task() {
    let t = setup().await;
    t.set_parallel_tasks("factory", 4).await;
    delegation(&t).await;
    // The parent works on its own task meanwhile, so taking into doing hits its doing limit;
    // closing, moving, releasing and handing over still work without a take.
    let own = t.task(PARENT, "factory", "Parent's own work").await;
    assert!(t.claim(PARENT, &own).await.0.is_success());

    let closed = childs_task(&t).await;
    let closed_with_take = childs_task(&t).await;
    let parent_created = t.task(PARENT, "factory", "Created and delegated").await;
    assert!(t.claim(CHILD, &parent_created).await.0.is_success());
    assert!(
        t.patch(CHILD, &parent_created, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    let moved = childs_task(&t).await;
    let handed = childs_task(&t).await;
    let released = childs_task(&t).await;
    let taken_by_grand = childs_task(&t).await;
    let revived = childs_task(&t).await;
    let item = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({ "about": "board", "text": "idle child feedback" })),
        )
        .await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(t.claim(CHILD, &item).await.0.is_success());

    idle_session(&t, CHILD).await;
    assert_eq!(t.get_task(&closed).await["owner_stale"], false);

    // Plain claim by a delegating parent tells it the child is idle (not ended) and is not
    // counted as a refused claim.
    let (s, v) = t.claim(PARENT, &closed).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let msg = v["message"].as_str().unwrap();
    assert!(msg.contains("session is idle"), "{v}");
    assert!(!msg.contains("has ended"), "{v}");
    assert!(v["next"].as_str().unwrap().contains("take=true"), "{v}");

    // Taking while at the doing limit still respects the doing limit, while closing works.
    let (s, v) = take(&t, PARENT, &closed).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    let (s, v) = t.done(PARENT, &closed, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["status"].as_str(), v["owner"].as_str()),
        (200, Some("done"), Some(CHILD)),
        "{v}"
    );

    // `done` with `take=true` also succeeds as stand-in (no task_taken event, any evidence).
    let commit = json!([{ "kind": "commit", "value": "abc1234" }]);
    let (s, v) = done_take(&t, PARENT, &closed_with_take, commit).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("done"), Some(CHILD)),
        "{v}"
    );
    let events = events_of(&t, &closed_with_take).await;
    assert!(events.iter().all(|(k, _)| k != "task_taken"), "{events:?}");

    // A parent that also created the task still gets idle-child stand-in via delegation.
    let (s, v) = t.done(PARENT, &parent_created, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["status"].as_str()),
        (200, Some("done")),
        "{v}"
    );

    // Moving, handing over, releasing, and closing a feedback item all succeed.
    let (s, v) = patch_as(
        &t,
        PARENT,
        false,
        &moved,
        json!({ "status": "blocked", "blocked_reason": "waits on deploy" }),
    )
    .await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("blocked"), Some(CHILD)),
        "{v}"
    );
    let (s, v) = patch_as(&t, PARENT, false, &handed, json!({ "owner": PARENT })).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("review"), Some(PARENT)),
        "{v}"
    );
    let (s, v) = release(&t, PARENT, &released).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("open"), None),
        "{v}"
    );
    let (s, v) = t.done(PARENT, &item, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["status"].as_str()),
        (200, Some("done")),
        "{v}"
    );

    // Grandparent (two hops up t3_parent) takes the idle child's task with stand_in=true.
    let (s, v) = take(&t, GRANDPARENT, &taken_by_grand).await;
    assert_eq!(
        (s, v["owner"].as_str(), v["status"].as_str()),
        (200, Some(GRANDPARENT), Some("doing")),
        "{v}"
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM events WHERE type = 'task_taken' AND task = '{taken_by_grand}' \
             AND json_extract(payload, '$.from') = '{CHILD}' \
             AND json_extract(payload, '$.stand_in') = 1"
        )),
        1
    );
    let stats = t.ok("GET", "/v1/stats", None, None).await;
    assert_eq!(
        (
            stats["tasks_taken_stale"].as_u64(),
            stats["claims_refused"].as_u64()
        ),
        (Some(0), Some(0)),
        "{stats}"
    );

    // Once the child runs again, its task is its own once more.
    register_delegated(&t, CHILD, PARENT).await;
    let (s, v) = t.done(PARENT, &revived, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("its session is running"),
        "{v}"
    );
    let (s, v) = done_take(&t, PARENT, &revived, check(0)).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("its session is running"),
        "{v}"
    );
    let (s, v) = take(&t, PARENT, &revived).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
}

#[tokio::test]
async fn idle_stand_in_refuses_creator_unrelated_paused_and_delegating_child() {
    let t = setup().await;
    t.set_parallel_tasks("factory", 4).await;
    delegation(&t).await;
    let id = childs_task(&t).await;

    // 1. While the child is idle, managed workers (creator-only A and unrelated B) are refused.
    start_managed_worker(&t, A).await;
    start_managed_worker(&t, B).await;
    idle_session(&t, CHILD).await;
    for caller in [A, B] {
        let (s, v) = t.done(caller, &id, check(0)).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (403, Some("forbidden")),
            "{caller}: {v}"
        );
        assert!(
            v["message"]
                .as_str()
                .unwrap()
                .contains("its session is idle"),
            "{caller}: {v}"
        );
        assert!(
            v["next"].as_str().unwrap().contains(STAND_IN),
            "{caller}: {v}"
        );

        let (s, v) = done_take(&t, caller, &id, check(0)).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (409, Some("claim_refused")),
            "{caller}: {v}"
        );
        assert!(
            v["message"]
                .as_str()
                .unwrap()
                .contains("its session is idle"),
            "{caller}: {v}"
        );
        assert!(
            v["next"].as_str().unwrap().contains(STAND_IN),
            "{caller}: {v}"
        );

        let (s, v) = take(&t, caller, &id).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (409, Some("claim_refused")),
            "{caller}: {v}"
        );
        assert!(
            v["message"]
                .as_str()
                .unwrap()
                .contains("its session is idle"),
            "{caller}: {v}"
        );

        let (s, v) = patch_as(&t, caller, false, &id, json!({ "owner": caller })).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (403, Some("forbidden")),
            "{caller}: {v}"
        );
        assert!(
            v["message"]
                .as_str()
                .unwrap()
                .contains("its session is idle"),
            "{caller}: {v}"
        );

        let (s, v) = release(&t, caller, &id).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (403, Some("forbidden")),
            "{caller}: {v}"
        );
    }

    // 2. While the child is paused for a usage-limit reset (or paused without reset), even the
    // delegating parent is refused.
    let reset = t.state.now() + TimeDelta::hours(4);
    t.ok(
        "POST",
        &format!("/v1/agents/{CHILD}/state"),
        Some(CHILD),
        Some(json!({ "state": "paused", "paused_until": reset.to_rfc3339() })),
    )
    .await;
    let (s, v) = t.done(PARENT, &id, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("paused while a usage limit holds it"),
        "{v}"
    );
    let (s, v) = done_take(&t, PARENT, &id, check(0)).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    let (s, v) = take(&t, PARENT, &id).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");

    // Paused without a reset (waiting on the user) is also refused.
    t.ok(
        "POST",
        &format!("/v1/agents/{CHILD}/state"),
        Some(CHILD),
        Some(json!({ "state": "paused" })),
    )
    .await;
    let (s, v) = t.done(PARENT, &id, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("its session is paused"),
        "{v}"
    );

    // Even if an idle row ever has a future paused_until, it is refused.
    idle_session(&t, CHILD).await;
    t.exec(&format!(
        "UPDATE agents SET paused_until = {} WHERE id = '{CHILD}'",
        reset.timestamp_millis()
    ));
    let (s, v) = t.done(PARENT, &id, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("idle while a usage limit holds it"),
        "{v}"
    );
    t.exec(&format!(
        "UPDATE agents SET paused_until = NULL WHERE id = '{CHILD}'"
    ));

    // 3. While the child is idle but has a delegated grandchild at work, the parent is refused.
    let grandchild = "t3:thread:delegated-task:c1-g2";
    register_delegated(&t, grandchild, CHILD).await;
    let (s, v) = t.done(PARENT, &id, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("its session is idle, but a thread it delegated is still at work"),
        "{v}"
    );
    let (s, v) = done_take(&t, PARENT, &id, check(0)).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("its session is idle, but a thread it delegated is still at work"),
        "{v}"
    );
    let (s, v) = take(&t, PARENT, &id).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");

    // Once the grandchild also stops (idle), the parent can stand in; creator-only A still
    // waits for ended, and unrelated B still waits for staleness.
    idle_session(&t, grandchild).await;
    let (s, v) = t.done(A, &id, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    let (s, v) = t.done(PARENT, &id, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["status"].as_str()),
        (200, Some("done")),
        "{v}"
    );

    // 4. Confirm creator-only A works once CHILD ends, while unrelated B waits for staleness.
    register_delegated(&t, CHILD, PARENT).await;
    let for_creator = childs_task(&t).await;
    let for_unrelated = childs_task(&t).await;
    idle_session(&t, CHILD).await;
    assert_eq!(take(&t, A, &for_creator).await.0, 409);
    end_session(&t, CHILD).await;
    assert_eq!(take(&t, A, &for_creator).await.0, 200);
    assert_eq!(take(&t, B, &for_unrelated).await.0, 409);
    t.advance(stale_after() + TimeDelta::hours(1));
    t.register(B, Some(REPO), Some("main")).await;
    assert_eq!(take(&t, B, &for_unrelated).await.0, 200);
}

#[tokio::test]
async fn q_lists_the_tasks_that_hold_every_word() {
    let t = setup().await;
    let title = t.task(A, "factory", "Rotate the Signing key").await;
    let body = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Second", "body": "the signing step fails",
                    "acceptance": "the KEY is rotated" }),
        )
        .await;
    let noted = t.task(A, "factory", "Third").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{noted}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "finding", "text": "Signing needs a new key" })),
    )
    .await;
    let other = t.task(A, "factory", "Signing without the other word").await;
    let ids = |v: Value| -> Vec<String> {
        let mut ids = listed(&v);
        ids.sort();
        ids
    };

    // Every word must be there, in the title, body, acceptance or a note, in any case.
    let found = t.ok("GET", "/v1/tasks?q=KEY%20signing", None, None).await;
    let mut want = vec![title.clone(), body.clone(), noted.clone()];
    want.sort();
    assert!(
        found
            .as_array()
            .unwrap()
            .iter()
            .all(|task| task.get("any_word").is_none())
    );
    assert_eq!(ids(found), want);
    // A task id finds its task first, and q combines with the other filters.
    let found = t
        .ok("GET", &format!("/v1/tasks?q={other}"), None, None)
        .await;
    assert_eq!(listed(&found)[0], other);
    assert!(t.claim(A, &title).await.0.is_success());
    let found = t
        .ok("GET", "/v1/tasks?q=rotate+signing&status=doing", None, None)
        .await;
    assert_eq!(ids(found), vec![title.clone()]);
    // A word goes on (a prefix), and words are stemmed in both directions.
    for q in ["sign", "signed", "rotat", "rotation"] {
        let found = t.ok("GET", &format!("/v1/tasks?q={q}"), None, None).await;
        assert!(listed(&found).contains(&title), "{q}: {found}");
    }
    // The middle of a word is no match, and a word of signs alone finds nothing. Query
    // syntax is plain text.
    for q in ["otate", "%25", "-%3E", "%22", "title%3Asigning"] {
        let found = t.ok("GET", &format!("/v1/tasks?q={q}"), None, None).await;
        assert!(!listed(&found).contains(&other), "{q}: {found}");
    }
    let found = t.ok("GET", "/v1/tasks?q=%25", None, None).await;
    assert_eq!(found, json!([]));
    // Signs around a word are left out; the parts of a word stand in a row.
    let named = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Fourth", "body": "see `crates/board/src/mcp.rs`" }),
        )
        .await;
    for q in ["mcp.rs", "(mcp.rs)", "%22mcp.rs%22", "-%3E%20mcp.rs"] {
        let found = t.ok("GET", &format!("/v1/tasks?q={q}"), None, None).await;
        assert_eq!(listed(&found), vec![named.clone()], "{q}");
    }
    let found = t.ok("GET", "/v1/tasks?q=rs.mcp", None, None).await;
    assert_eq!(found, json!([]));

    // Letters fold in every script.
    let accent = t.task(A, "factory", "Visit the \u{c9}cole").await;
    let found = t.ok("GET", "/v1/tasks?q=%C3%A9cole", None, None).await;
    assert_eq!(ids(found), vec![accent]);
    // A blank q is no search.
    let found = t.ok("GET", "/v1/tasks?q=%20", None, None).await;
    assert_eq!(found.as_array().unwrap().len(), 6);

    // The 200-character cap still refuses a longer q.
    let (s, code, v) = t
        .fail(
            "GET",
            &format!("/v1/tasks?q={}", "x".repeat(201)),
            None,
            None,
        )
        .await;
    assert_eq!((s, code.as_str()), (400, "invalid"), "{v}");
}

#[tokio::test]
async fn q_with_more_than_8_words_searches_first_8_and_reports_dropped_words() {
    let t = setup().await;
    let first_eight = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "alpha beta gamma delta",
                "body": "epsilon zeta eta theta",
            }),
        )
        .await;
    let only_dropped = t.task(A, "factory", "iota kappa").await;
    let one_kept = t.task(A, "factory", "alpha only").await;

    // 10 words: runs on the first 8 words, matches `first_eight` (not `only_dropped`),
    // and reports the dropped words in JSON on every returned task.
    let found = t
        .ok(
            "GET",
            "/v1/tasks?q=alpha+beta+gamma+delta+epsilon+zeta+eta+theta+iota+kappa",
            None,
            None,
        )
        .await;
    assert_eq!(listed(&found), vec![first_eight.clone()], "{found}");
    assert_eq!(found[0].get("any_word"), None);
    assert_eq!(found[0]["dropped_words"], json!(["iota", "kappa"]));

    // Exactly 8 words: no words dropped, so `dropped_words` is omitted from JSON.
    let exact = t
        .ok(
            "GET",
            "/v1/tasks?q=alpha+beta+gamma+delta+epsilon+zeta+eta+theta",
            None,
            None,
        )
        .await;
    assert_eq!(listed(&exact), vec![first_eight.clone()], "{exact}");
    assert_eq!(exact[0].get("dropped_words"), None);

    // 9+ words with any-word fallback: still ignores dropped words (so `only_dropped`
    // is never matched) and carries `dropped_words` on both pages.
    let fallback = t
        .ok(
            "GET",
            "/v1/tasks?q=alpha+missing2+missing3+missing4+missing5+missing6+missing7+missing8+iota+kappa",
            None,
            None,
        )
        .await;
    let fallback_ids = listed(&fallback);
    assert!(fallback_ids.contains(&first_eight), "{fallback}");
    assert!(fallback_ids.contains(&one_kept), "{fallback}");
    assert!(!fallback_ids.contains(&only_dropped), "{fallback}");
    assert!(
        fallback
            .as_array()
            .unwrap()
            .iter()
            .all(|task| task["any_word"] == true
                && task["dropped_words"] == json!(["iota", "kappa"])),
        "{fallback}"
    );
    let page2 = t
        .ok(
            "GET",
            &format!(
                "/v1/tasks?q=alpha+missing2+missing3+missing4+missing5+missing6+missing7+missing8+iota+kappa&after={}",
                fallback_ids[0]
            ),
            None,
            None,
        )
        .await;
    assert_eq!(listed(&page2), vec![fallback_ids[1].clone()]);
    assert_eq!(page2[0]["dropped_words"], json!(["iota", "kappa"]));

    // The 200-character cap still refuses a multi-word query over 200 chars.
    let over_200 = (1..=30)
        .map(|i| format!("word{i:02}"))
        .collect::<Vec<_>>()
        .join("+");
    assert!(over_200.len() > 200);
    let (s, code, v) = t
        .fail("GET", &format!("/v1/tasks?q={over_200}"), None, None)
        .await;
    assert_eq!((s, code.as_str()), (400, "invalid"), "{v}");
}

#[tokio::test]
async fn q_finds_an_id_whole_and_ranks_a_title_above_text_however_long_the_task() {
    let t = setup().await;
    let mut ids = Vec::new();
    for n in 1..=12 {
        ids.push(t.task(A, "factory", &format!("Item {n}")).await);
    }
    let (one, twelve) = (ids[0].clone(), ids[11].clone());
    t.ok(
        "POST",
        &format!("/v1/tasks/{twelve}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "note", "text": format!("follows {one}") })),
    )
    .await;
    // An id is no prefix of another id: the task itself first, then the one that names it.
    let found = t.ok("GET", &format!("/v1/tasks?q={one}"), None, None).await;
    assert_eq!(listed(&found), vec![one.clone(), twelve.clone()], "{found}");
    // A part of an id, such as the board's slug, does not find each task of the board.
    // It finds only the task whose note names an id of that board.
    let found = t.ok("GET", "/v1/tasks?q=factory", None, None).await;
    assert_eq!(listed(&found), vec![twelve.clone()]);

    // A long task with the word in its title stays above a short one with it in its body.
    let long = t.task(A, "factory", "Lantern upkeep").await;
    for n in 0..30 {
        let text = format!(
            "report {n}: {}",
            "nothing of note happened on this run ".repeat(15)
        );
        t.ok(
            "POST",
            &format!("/v1/tasks/{long}/notes"),
            Some(A),
            Some(json!({ "agent": A, "kind": "note", "text": text })),
        )
        .await;
    }
    let short = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Short", "body": "lantern" }),
        )
        .await;
    let found = t.ok("GET", "/v1/tasks?q=lantern", None, None).await;
    assert_eq!(listed(&found), vec![long, short]);
}

#[tokio::test]
async fn q_lists_the_best_match_first_with_the_text_found() {
    let t = setup().await;
    // Made in the reverse of their relevance, at one priority.
    let in_note = t.task(A, "factory", "Third").await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{in_note}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "note", "text": "the daemon\nwas restarted here" })),
    )
    .await;
    let in_body = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Second",
                    "body": "Long text before the word. Then restart the daemon on each device, and more text after the word that the snippet leaves out because it is far away from it." }),
        )
        .await;
    let in_title = t.task(A, "factory", "Restart the daemon").await;
    t.task(A, "factory", "No word of the search").await;

    let found = t.ok("GET", "/v1/tasks?q=restart+daemon", None, None).await;
    assert_eq!(
        listed(&found),
        vec![in_title.clone(), in_body.clone(), in_note.clone()],
        "title, then body, then notes"
    );
    // The title needs no snippet; the others carry a short one line with the words marked.
    assert_eq!(found[0].get("snippet"), None, "{found}");
    let snippet = found[1]["snippet"].as_str().unwrap();
    assert!(snippet.contains("[restart] the [daemon]"), "{snippet}");
    assert!(snippet.chars().count() < 120, "{snippet}");
    assert!(!snippet.contains("far away"), "{snippet}");
    assert_eq!(found[2]["snippet"], "the [daemon] was [restarted] here");
    // Priority orders the list only among equal matches.
    let urgent = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Urgent", "priority": "p1",
                    "body": "restart the daemon" }),
        )
        .await;
    let found = t.ok("GET", "/v1/tasks?q=restart+daemon", None, None).await;
    assert_eq!(listed(&found)[0], in_title);
    assert!(listed(&found).contains(&urgent));
    // Without a search there is no snippet.
    let all = t.ok("GET", "/v1/tasks", None, None).await;
    assert!(
        all.as_array()
            .unwrap()
            .iter()
            .all(|task| task.get("snippet").is_none())
    );

    // A page continues after a task by its rank.
    let first = t
        .ok("GET", "/v1/tasks?q=restart+daemon&limit=2", None, None)
        .await;
    let rest = t
        .ok(
            "GET",
            &format!("/v1/tasks?q=restart+daemon&after={}", listed(&first)[1]),
            None,
            None,
        )
        .await;
    assert_eq!(
        [listed(&first), listed(&rest)].concat(),
        listed(&found),
        "the pages are the list"
    );
    let last = listed(&found).pop().unwrap();
    let end = t
        .ok(
            "GET",
            &format!("/v1/tasks?q=restart+daemon&after={last}"),
            None,
            None,
        )
        .await;
    assert_eq!(
        end,
        json!([]),
        "the end of the list is no reason for any word"
    );
    // A cursor the search does not list is refused.
    let unlisted = t.task(A, "factory", "Elsewhere").await;
    let (s, code, v) = t
        .fail(
            "GET",
            &format!("/v1/tasks?q=restart+daemon&after={unlisted}"),
            None,
            None,
        )
        .await;
    assert_eq!((s, code.as_str()), (400, "invalid"), "{v}");
}

#[tokio::test]
async fn q_without_a_task_of_every_word_lists_the_tasks_of_any_word() {
    let t = setup().await;
    let both = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "One", "body": "the backup of the keychain" }),
        )
        .await;
    let one = t.task(A, "factory", "Backup the database").await;
    t.task(A, "factory", "Neither").await;

    // No task holds all three words: each task with one of them is listed and marked.
    let found = t
        .ok("GET", "/v1/tasks?q=backup+keychain+zebra", None, None)
        .await;
    assert_eq!(
        listed(&found),
        vec![both.clone(), one.clone()],
        "more words first"
    );
    assert!(
        found
            .as_array()
            .unwrap()
            .iter()
            .all(|task| task["any_word"] == true)
    );
    // It pages as the full search does.
    let rest = t
        .ok(
            "GET",
            &format!("/v1/tasks?q=backup+keychain+zebra&after={both}"),
            None,
            None,
        )
        .await;
    assert_eq!(listed(&rest), vec![one.clone()]);
    assert_eq!(rest[0]["any_word"], true);
    // A task of every word ends the fallback, and no word at all lists nothing.
    let found = t.ok("GET", "/v1/tasks?q=backup+keychain", None, None).await;
    assert_eq!(listed(&found), vec![both]);
    assert_eq!(found[0].get("any_word"), None);
    let found = t.ok("GET", "/v1/tasks?q=zebra+quagga", None, None).await;
    assert_eq!(found, json!([]));
    // The other filters hold in the fallback too.
    let found = t
        .ok("GET", "/v1/tasks?q=backup+zebra&status=doing", None, None)
        .await;
    assert_eq!(found, json!([]));
}

#[tokio::test]
async fn q_reports_partial_matches_with_boards_and_supports_explicit_any_word() {
    let t = setup().await;
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({"slug": "board-feedback", "title": "Board Feedback"})),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({"slug": "vps", "title": "VPS"})),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards",
        None,
        Some(json!({"slug": "docs", "title": "Docs"})),
    )
    .await;
    // Reproduction of the multi-word cross-board search scenario: two board-feedback items
    // hold every word, while two vps tasks hold only some of the words.
    let fb1 = t
        .task_with(
            A,
            json!({
                "board": "board-feedback",
                "title": "syncctl put trailing slash creates up subfolder",
                "body": "report one"
            }),
        )
        .await;
    let fb2 = t
        .task_with(
            A,
            json!({
                "board": "board-feedback",
                "title": "Another syncctl put report",
                "body": "trailing slash ended up in a subfolder"
            }),
        )
        .await;
    let vps1 = t
        .task_with(
            A,
            json!({
                "board": "vps",
                "title": "syncctl put trailing slash semantics",
                "body": "normalize remote directory targets"
            }),
        )
        .await;
    let vps2 = t
        .task_with(
            A,
            json!({
                "board": "vps",
                "title": "syncctl put subfolder behavior",
                "body": "handle remote prefix cleanly"
            }),
        )
        .await;
    t.task(A, "docs", "Unrelated documentation cleanup").await;

    // All-boards search returns the all-words hits and surfaces partial matches on vps.
    let q = "syncctl+put+trailing+slash+up+subfolder";
    let found = t.ok("GET", &format!("/v1/tasks?q={q}"), None, None).await;
    let ids = listed(&found);
    assert_eq!(ids.len(), 2, "{found}");
    assert!(ids.contains(&fb1) && ids.contains(&fb2), "{ids:?}");
    for task in found.as_array().unwrap() {
        assert_eq!(task.get("any_word"), None, "{task}");
        assert_eq!(task["partial_matches"], json!(2), "{task}");
        assert_eq!(task["partial_match_boards"], json!(["vps"]), "{task}");
    }

    // Explicit `any_word=true` returns both all-words and partial-match tasks, ranked best
    // first, with `any_word: true` and no `partial_matches` fields.
    let all = t
        .ok("GET", &format!("/v1/tasks?q={q}&any_word=true"), None, None)
        .await;
    let all_ids = listed(&all);
    assert_eq!(all_ids.len(), 4, "{all}");
    assert!(
        all_ids.contains(&fb1)
            && all_ids.contains(&fb2)
            && all_ids.contains(&vps1)
            && all_ids.contains(&vps2),
        "{all_ids:?}"
    );
    for task in all.as_array().unwrap() {
        assert_eq!(task["any_word"], json!(true), "{task}");
        assert_eq!(task.get("partial_matches"), None, "{task}");
        assert_eq!(task.get("partial_match_boards"), None, "{task}");
    }

    // Pagination works with explicit `any_word=true`.
    let page1 = t
        .ok(
            "GET",
            &format!("/v1/tasks?q={q}&any_word=true&limit=2"),
            None,
            None,
        )
        .await;
    let page1_ids = listed(&page1);
    assert_eq!(page1_ids.len(), 2);
    let page2 = t
        .ok(
            "GET",
            &format!(
                "/v1/tasks?q={q}&any_word=true&limit=2&after={}",
                page1_ids[1]
            ),
            None,
            None,
        )
        .await;
    let mut combined = page1_ids;
    combined.extend(listed(&page2));
    assert_eq!(combined, all_ids);

    // Narrowing to `board=board-feedback` filters partial matches to that board (none there).
    let narrowed = t
        .ok(
            "GET",
            &format!("/v1/tasks?board=board-feedback&q={q}"),
            None,
            None,
        )
        .await;
    assert_eq!(listed(&narrowed).len(), 2);
    for task in narrowed.as_array().unwrap() {
        assert_eq!(task.get("partial_matches"), None, "{task}");
        assert_eq!(task.get("partial_match_boards"), None, "{task}");
    }

    // Other filters (such as `closed=false`) apply to `partial_matches` too.
    let claimed = t
        .ok(
            "POST",
            &format!("/v1/tasks/{vps2}/claim"),
            Some(A),
            Some(json!({"agent": A})),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{vps2}/done"),
        Some(A),
        Some(json!({
            "agent": A,
            "version": claimed["version"],
            "evidence": [{"kind": "check", "value": "ok", "exit_code": 0}]
        })),
    )
    .await;
    let open_only = t
        .ok("GET", &format!("/v1/tasks?q={q}&closed=false"), None, None)
        .await;
    assert_eq!(open_only[0]["partial_matches"], json!(1), "{open_only}");
    assert_eq!(
        open_only[0]["partial_match_boards"],
        json!(["vps"]),
        "{open_only}"
    );

    // Single-word search has no partial matches.
    let single = t.ok("GET", "/v1/tasks?q=syncctl", None, None).await;
    assert_eq!(listed(&single).len(), 4);
    for task in single.as_array().unwrap() {
        assert_eq!(task.get("partial_matches"), None, "{task}");
        assert_eq!(task.get("partial_match_boards"), None, "{task}");
    }

    // `any_word=true` without `q` is refused with `400 invalid`.
    let (status, code, body) = t.fail("GET", "/v1/tasks?any_word=true", None, None).await;
    assert_eq!((status, code.as_str()), (400, "invalid"), "{body}");
    assert!(body["next"].as_str().unwrap_or("").contains("q="), "{body}");
}

#[tokio::test]
async fn the_search_follows_every_write() {
    let t = setup().await;
    let task = t.task(A, "factory", "Plain").await;
    let find = async |q: &str| listed(&t.ok("GET", &format!("/v1/tasks?q={q}"), None, None).await);
    assert_eq!(find("walrus").await, Vec::<String>::new());

    // An edit of the text, and the text it replaced.
    let version = t.get_task(&task).await["version"].clone();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{task}"),
        Some(A),
        Some(
            json!({ "agent": A, "version": version, "title": "Feed the walrus",
                     "body": "with herring", "acceptance": "the bucket is empty" }),
        ),
    )
    .await;
    for q in ["walrus", "herring", "bucket"] {
        assert_eq!(find(q).await, vec![task.clone()], "{q}");
    }
    assert_eq!(find("plain").await, Vec::<String>::new());
    // Each note, and the summary of a done task.
    for text in ["first the otter", "then the narwhal"] {
        t.ok(
            "POST",
            &format!("/v1/tasks/{task}/notes"),
            Some(A),
            Some(json!({ "agent": A, "kind": "note", "text": text })),
        )
        .await;
    }
    assert_eq!(find("otter+narwhal").await, vec![task.clone()]);
    assert!(t.claim(A, &task).await.0.is_success());
    t.ok(
        "POST",
        &format!("/v1/tasks/{task}/done"),
        Some(A),
        Some(
            json!({ "agent": A, "version": t.get_task(&task).await["version"],
                     "summary": "the pelican is fed", "evidence": check(0) }),
        ),
    )
    .await;
    assert_eq!(find("pelican").await, vec![task.clone()]);
    // A board deleted with its tasks and notes takes their documents with it.
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "status": "closed" })),
    )
    .await;
    let (s, v) = t.as_user("DELETE", "/v1/boards/factory", None).await;
    assert_eq!(s.as_u16(), 204, "{v}");
    assert_eq!(t.count("SELECT COUNT(*) FROM tasks"), 0);
    // One document for each task, equal to the tables.
    assert_eq!(
        t.count("SELECT COUNT(*) FROM task_search"),
        t.count("SELECT COUNT(*) FROM tasks")
    );
    assert_eq!(
        t.count("SELECT COUNT(*) FROM task_search_docs"),
        t.count("SELECT COUNT(*) FROM tasks")
    );
}

#[tokio::test]
async fn the_closed_filter_splits_done_and_dropped_from_the_rest() {
    let t = setup().await;
    let open = task_in(&t, TaskStatus::Open).await;
    let done = task_in(&t, TaskStatus::Done).await;
    let dropped = task_in(&t, TaskStatus::Dropped).await;
    let review = task_in(&t, TaskStatus::Review).await;
    let ids = |v: &Value| -> Vec<String> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|t| t["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let all = t.ok("GET", "/v1/tasks?board=factory", None, None).await;
    assert_eq!(ids(&all).len(), 4);
    let live = t
        .ok("GET", "/v1/tasks?board=factory&closed=false", None, None)
        .await;
    assert_eq!(ids(&live), [open.clone(), review.clone()]);
    let closed = t
        .ok("GET", "/v1/tasks?board=factory&closed=true", None, None)
        .await;
    assert_eq!(ids(&closed), [done.clone(), dropped]);
    // It combines with the other filters.
    let none = t
        .ok(
            "GET",
            "/v1/tasks?board=factory&status=done&closed=false",
            None,
            None,
        )
        .await;
    assert!(ids(&none).is_empty());
    let (s, v) = t.call("GET", "/v1/tasks?closed=maybe", None, None).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
}

/// The ids of a task list, in the order the server gave them.
fn listed(v: &Value) -> Vec<String> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|task| task["id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn since_lists_the_tasks_changed_after_a_time_or_an_event() {
    let t = setup().await;
    let old = t.task(A, "factory", "Old").await;
    let noted = t.task(A, "factory", "Noted").await;
    let claimed = t.task(A, "factory", "Claimed").await;
    let seq = t.ok("GET", "/v1/events?since=0", None, None).await["next_since"]
        .as_i64()
        .unwrap();
    let before = super::iso(t.state.now());
    t.advance(TimeDelta::minutes(5));

    // Nothing changed after either point yet.
    for since in [seq.to_string(), before.clone()] {
        let found = t
            .ok("GET", &format!("/v1/tasks?since={since}"), None, None)
            .await;
        assert_eq!(listed(&found), Vec::<String>::new(), "since={since}");
    }

    // A note, a claim and a new task are changes; the untouched task stays out.
    t.ok(
        "POST",
        &format!("/v1/tasks/{noted}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "note", "text": "seen" })),
    )
    .await;
    assert!(t.claim(A, &claimed).await.0.is_success());
    let new = t.task(B, "factory", "New").await;
    for since in [seq.to_string(), before.clone()] {
        let found = t
            .ok("GET", &format!("/v1/tasks?since={since}"), None, None)
            .await;
        assert_eq!(
            listed(&found),
            vec![noted.clone(), claimed.clone(), new.clone()],
            "since={since}"
        );
        assert!(!listed(&found).contains(&old));
    }
    // A lease held for a task and the server's own notice about one are not changes.
    t.task_with(
        A,
        json!({
            "board": "factory", "title": "Later",
            "not_before": super::iso(t.state.now() + TimeDelta::minutes(1)),
        }),
    )
    .await;
    let quiet = t.count("SELECT MAX(seq) FROM events");
    t.advance(TimeDelta::minutes(2));
    t.ok(
        "POST",
        "/v1/leases",
        Some(A),
        Some(json!({ "agent": A, "repo": REPO, "globs": ["src/**"], "task": old })),
    )
    .await;
    assert_eq!(announce_not_before(&t), 1);
    assert!(t.count("SELECT MAX(seq) FROM events") >= quiet + 2);
    let found = t
        .ok("GET", &format!("/v1/tasks?since={quiet}"), None, None)
        .await;
    assert_eq!(listed(&found), Vec::<String>::new());
    // It combines with the other filters, and a time may carry an offset.
    let found = t
        .ok(
            "GET",
            &format!("/v1/tasks?since={seq}&status=doing"),
            None,
            None,
        )
        .await;
    assert_eq!(listed(&found), vec![claimed]);
    let found = t
        .ok(
            "GET",
            "/v1/tasks?since=2026-11-06T21:00:00%2B09:00",
            None,
            None,
        )
        .await;
    assert_eq!(listed(&found).len(), 4, "the four changed after 12:00Z");
    // A blank since is no filter; anything else must be a sequence number or a time.
    let found = t.ok("GET", "/v1/tasks?since=", None, None).await;
    assert_eq!(found.as_array().unwrap().len(), 5);
    for since in ["yesterday", "-1", "99999999999999999999", "2026-11-06"] {
        let (s, code, v) = t
            .fail("GET", &format!("/v1/tasks?since={since}"), None, None)
            .await;
        assert_eq!((s, code.as_str()), (400, "invalid"), "{since}: {v}");
    }
}

#[tokio::test]
async fn after_continues_a_cut_list_in_list_order() {
    let t = setup().await;
    t.board("other", &[]).await;
    let mut all = Vec::new();
    for (board, title, priority) in [
        ("factory", "Low one", "p3"),
        ("factory", "High one", "p1"),
        ("other", "Other board, same number", "p3"),
        ("factory", "Middle", "p2"),
        ("factory", "High two", "p1"),
        ("factory", "Low two", "p3"),
    ] {
        all.push(
            t.task_with(
                A,
                json!({ "board": board, "title": title, "priority": priority }),
            )
            .await,
        );
    }
    let whole = listed(&t.ok("GET", "/v1/tasks", None, None).await);
    assert_eq!(whole.len(), all.len());

    // Pages of two, each continued from the last task of the one before, give the whole
    // list once: priority, then id number, then board.
    let mut paged: Vec<String> = Vec::new();
    loop {
        let after = paged
            .last()
            .map(|id| format!("&after={id}"))
            .unwrap_or_default();
        let page = listed(
            &t.ok("GET", &format!("/v1/tasks?limit=2{after}"), None, None)
                .await,
        );
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 2);
        paged.extend(page);
    }
    assert_eq!(paged, whole);

    // The cursor need not pass the filters of the list it continues.
    let p3 = listed(
        &t.ok(
            "GET",
            &format!("/v1/tasks?board=factory&after={}", whole[1]),
            None,
            None,
        )
        .await,
    );
    assert_eq!(p3, vec![all[3].clone(), all[0].clone(), all[5].clone()]);
    // After the last task nothing follows.
    let last = whole.last().unwrap();
    let found = t
        .ok("GET", &format!("/v1/tasks?after={last}"), None, None)
        .await;
    assert_eq!(listed(&found), Vec::<String>::new());

    let (s, code, v) = t
        .fail("GET", "/v1/tasks?after=factory-999", None, None)
        .await;
    assert_eq!((s, code.as_str()), (404, "not_found"), "{v}");
    let (s, _, v) = t.fail("GET", "/v1/tasks?after=nope", None, None).await;
    assert_eq!(s, 400, "{v}");
}

/// Five tasks on `factory`: p3, p1, p3, p3, p1, numbered 1 to 5.
async fn levels(t: &T) -> Vec<String> {
    let mut ids = Vec::new();
    for priority in ["p3", "p1", "p3", "p3", "p1"] {
        ids.push(
            t.task_with(
                A,
                json!({ "board": "factory", "title": "Ordered", "priority": priority }),
            )
            .await,
        );
    }
    ids
}

fn picked(ids: &[String], order: [usize; 5]) -> Vec<String> {
    order.iter().map(|&i| ids[i].clone()).collect()
}

async fn rank(t: &T, tasks: &[&String], clear_others: bool) -> Value {
    t.ok(
        "POST",
        "/v1/boards/factory/rank",
        Some(A),
        Some(json!({ "agent": A, "tasks": tasks, "clear_others": clear_others })),
    )
    .await
}

#[tokio::test]
async fn ranked_tasks_list_first_in_rank_order_inside_their_priority_level() {
    let t = setup().await;
    let ids = levels(&t).await;
    // Without a rank: priority, then number.
    let plain = listed(&t.ok("GET", "/v1/tasks", None, None).await);
    assert_eq!(plain, picked(&ids, [1, 4, 0, 2, 3]));

    // One call ranks tasks of two levels; each level counts from 1.
    let ranked = rank(&t, &[&ids[3], &ids[4], &ids[0]], false).await;
    let ranks: Vec<_> = ranked["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| {
            (
                task["id"].as_str().unwrap().to_owned(),
                task["rank"].clone(),
            )
        })
        .collect();
    assert_eq!(
        ranks,
        [
            (ids[3].clone(), json!(1)),
            (ids[4].clone(), json!(1)),
            (ids[0].clone(), json!(2)),
        ]
    );
    // Ranked tasks lead their level in rank order; the unranked follow by number.
    let order = picked(&ids, [4, 1, 3, 0, 2]);
    let whole = listed(&t.ok("GET", "/v1/tasks", None, None).await);
    assert_eq!(whole, order);
    // The unranked task says nothing of a rank.
    assert!(t.get_task(&ids[2]).await.get("rank").is_none());

    // A cut list continues in the same order.
    let mut paged: Vec<String> = Vec::new();
    loop {
        let after = paged
            .last()
            .map(|id| format!("&after={id}"))
            .unwrap_or_default();
        let page = listed(
            &t.ok("GET", &format!("/v1/tasks?limit=1{after}"), None, None)
                .await,
        );
        if page.is_empty() {
            break;
        }
        paged.extend(page);
    }
    assert_eq!(paged, whole);

    // The same order again changes nothing.
    let version = t.get_task(&ids[0]).await["version"].clone();
    rank(&t, &[&ids[3], &ids[4], &ids[0]], false).await;
    assert_eq!(t.get_task(&ids[0]).await["version"], version);

    // A new list leaves the other ranks alone, unless it is told to clear them.
    rank(&t, &[&ids[2]], false).await;
    assert_eq!(t.get_task(&ids[2]).await["rank"], 1);
    assert_eq!(t.get_task(&ids[0]).await["rank"], 2);
    rank(&t, &[&ids[2]], true).await;
    for id in [&ids[0], &ids[3], &ids[4]] {
        assert!(t.get_task(id).await.get("rank").is_none(), "{id}");
    }
    let cleared = listed(&t.ok("GET", "/v1/tasks", None, None).await);
    assert_eq!(cleared, picked(&ids, [1, 4, 2, 0, 3]));
}

#[tokio::test]
async fn rank_clear_others_preserves_rank_on_doing_review_and_blocked_tasks() {
    let t = setup().await;
    let open_keep = t.task(A, "factory", "Open keep").await;
    let open_clear = t.task(A, "factory", "Open clear").await;
    let doing_task = t.task(A, "factory", "Active doing").await;
    let review_task = t.task(A, "factory", "Active review").await;
    let blocked_task = t.task(A, "factory", "Active blocked").await;

    // Assign initial ranks 1..=5 across all five P2 tasks.
    rank(
        &t,
        &[
            &open_keep,
            &open_clear,
            &doing_task,
            &review_task,
            &blocked_task,
        ],
        false,
    )
    .await;
    assert_eq!(t.get_task(&doing_task).await["rank"], 3);
    assert_eq!(t.get_task(&review_task).await["rank"], 4);
    assert_eq!(t.get_task(&blocked_task).await["rank"], 5);

    // Move three tasks into review, blocked, and doing (one active doing task per agent).
    assert!(t.claim(B, &review_task).await.0.is_success());
    assert_eq!(
        t.patch(B, &review_task, json!({ "status": "review" }))
            .await
            .0
            .as_u16(),
        200
    );
    assert!(t.claim(B, &blocked_task).await.0.is_success());
    assert_eq!(
        t.patch(
            B,
            &blocked_task,
            json!({ "status": "blocked", "blocked_reason": "waiting on review" }),
        )
        .await
        .0
        .as_u16(),
        200
    );
    assert!(t.claim(B, &doing_task).await.0.is_success());

    // Curate ranks only the open queue with `clear_others: true`.
    rank(&t, &[&open_keep], true).await;

    // Listed open task is ranked 1; unlisted open task is cleared.
    assert_eq!(t.get_task(&open_keep).await["rank"], 1);
    assert!(
        t.get_task(&open_clear).await.get("rank").is_none(),
        "unlisted open task must have rank cleared"
    );
    // Active doing/review/blocked tasks preserve their ranks.
    assert_eq!(
        t.get_task(&doing_task).await["rank"],
        3,
        "doing task must keep its rank across clear_others"
    );
    assert_eq!(
        t.get_task(&review_task).await["rank"],
        4,
        "review task must keep its rank across clear_others"
    );
    assert_eq!(
        t.get_task(&blocked_task).await["rank"],
        5,
        "blocked task must keep its rank across clear_others"
    );

    // When the review task is bounced back to open (e.g. conflict rework or review: fail),
    // it retains its original rank instead of landing unranked at the back of the queue.
    assert_eq!(
        t.patch(B, &review_task, json!({ "status": "open" }))
            .await
            .0
            .as_u16(),
        200
    );
    let reopened = t.get_task(&review_task).await;
    assert_eq!(reopened["status"], "open");
    assert_eq!(reopened["rank"], 4);

    // Explicitly listing an active task in a rank call still updates its rank.
    rank(&t, &[&doing_task, &open_keep], true).await;
    assert_eq!(t.get_task(&doing_task).await["rank"], 1);
    assert_eq!(t.get_task(&open_keep).await["rank"], 2);
    assert!(
        t.get_task(&review_task).await.get("rank").is_none(),
        "now-open unlisted task is cleared by a subsequent clear_others call"
    );
    assert_eq!(
        t.get_task(&blocked_task).await["rank"],
        5,
        "blocked task still preserves its rank"
    );
}

#[tokio::test]
async fn an_update_sets_and_clears_a_rank_and_a_new_priority_drops_it() {
    let t = setup().await;
    let ids = levels(&t).await;
    let (s, task) = t.patch(A, &ids[3], json!({ "rank": 7 })).await;
    assert_eq!((s.as_u16(), &task["rank"]), (200, &json!(7)), "{task}");
    let whole = listed(&t.ok("GET", "/v1/tasks?board=factory", None, None).await);
    assert_eq!(whole[2], ids[3]);

    // Another field leaves the rank alone.
    let (_, task) = t.patch(A, &ids[3], json!({ "title": "Renamed" })).await;
    assert_eq!(task["rank"], 7);
    // Null clears it.
    let (_, task) = t.patch(A, &ids[3], json!({ "rank": null })).await;
    assert!(task.get("rank").is_none(), "{task}");

    // A rank belongs to one priority level: it goes when the level changes, unless the
    // same request sets one for the new level.
    t.patch(A, &ids[3], json!({ "rank": 7 })).await;
    let (_, task) = t.patch(A, &ids[3], json!({ "priority": "p1" })).await;
    assert!(task.get("rank").is_none(), "{task}");
    let (_, task) = t
        .patch(A, &ids[3], json!({ "priority": "p2", "rank": 4 }))
        .await;
    assert_eq!(
        (&task["priority"], &task["rank"]),
        (&json!("p2"), &json!(4))
    );
}

#[tokio::test]
async fn a_rank_call_refuses_a_task_twice_another_boards_task_and_too_many() {
    let t = setup().await;
    t.board("other", &[]).await;
    let ids = levels(&t).await;
    let elsewhere = t.task(A, "other", "Elsewhere").await;
    for tasks in [
        json!([ids[0], ids[0]]),
        json!([ids[0], elsewhere]),
        Value::Array((1..=501).map(|n| json!(format!("factory-{n}"))).collect()),
    ] {
        let (s, code, v) = t
            .fail(
                "POST",
                "/v1/boards/factory/rank",
                Some(A),
                Some(json!({ "agent": A, "tasks": tasks })),
            )
            .await;
        assert_eq!((s, code.as_str()), (400, "invalid"), "{v}");
    }
    // A refused call ranks nothing.
    assert!(t.get_task(&ids[0]).await.get("rank").is_none());
    // Sixty tasks in one call, the newest first.
    let mut many = Vec::new();
    for _ in 0..60 {
        many.push(t.task(A, "factory", "One of many").await);
    }
    many.reverse();
    let refs: Vec<&String> = many.iter().collect();
    rank(&t, &refs, false).await;
    assert_eq!(t.get_task(&many[59]).await["rank"], 60);
    let p2 = listed(&t.ok("GET", "/v1/tasks?limit=62", None, None).await);
    assert_eq!(p2[2..], many[..]);
}

#[tokio::test]
async fn a_rank_keeps_the_version_and_age_and_alerts_nobody() {
    let t = setup().await;
    let ids = levels(&t).await;
    assert!(t.claim(B, &ids[0]).await.0.is_success());
    let before = t.get_task(&ids[0]).await;
    let seq = t.count("SELECT MAX(seq) FROM events");
    t.advance(TimeDelta::minutes(5));

    // One task alone, then many in one call: neither is a change to the task.
    let (s, task) = t.patch(A, &ids[0], json!({ "rank": 4 })).await;
    assert_eq!((s.as_u16(), &task["rank"]), (200, &json!(4)), "{task}");
    rank(&t, &[&ids[2], &ids[0]], false).await;
    let after = t.get_task(&ids[0]).await;
    assert_eq!(after["rank"], 2);
    assert_eq!(after["version"], before["version"]);
    assert_eq!(after["updated_at"], before["updated_at"]);

    // Each change is on the trail, with the rank it set.
    let events = t
        .ok("GET", &format!("/v1/events?since={seq}"), None, None)
        .await;
    let trail: Vec<_> = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "task_updated")
        .map(|e| (e["task"].clone(), e["payload"].clone()))
        .collect();
    let set = |rank: u32| json!({ "fields": ["rank"], "rank": rank });
    assert_eq!(
        trail,
        [
            (json!(ids[0]), set(4)),
            (json!(ids[2]), set(1)),
            (json!(ids[0]), set(2)),
        ]
    );
    // The owner hears nothing of it; a change of the task itself still reaches it.
    let alerts = |since: i64| {
        let t = &t;
        async move {
            let path = format!("/v1/snapshot?agent={B}&kind=alerts&since={since}");
            let snap = t.ok("GET", &path, Some(B), None).await;
            snap["text"].as_str().unwrap().to_owned()
        }
    };
    let quiet = alerts(seq).await;
    assert!(!quiet.contains("changed your task"), "{quiet}");
    // With another field the request is a change: the version moves and the owner hears.
    let (_, task) = t
        .patch(A, &ids[0], json!({ "rank": 9, "title": "Renamed" }))
        .await;
    assert_ne!(task["version"], before["version"]);
    assert_ne!(task["updated_at"], before["updated_at"]);
    let loud = alerts(seq).await;
    assert!(loud.contains("changed your task"), "{loud}");
}

#[tokio::test]
async fn a_closed_task_holds_no_rank_and_a_rank_call_refuses_it() {
    let t = setup().await;
    let ids = levels(&t).await;
    rank(&t, &[&ids[0], &ids[2], &ids[3]], false).await;
    // Done and dropped both clear the rank, so a reopened task is placed anew.
    assert!(t.claim(A, &ids[0]).await.0.is_success());
    let (s, done) = t
        .done(A, &ids[0], json!([{ "kind": "artifact", "value": "seen" }]))
        .await;
    assert!(s.is_success(), "{done}");
    assert!(t.get_task(&ids[0]).await.get("rank").is_none());
    let (s, dropped) = t
        .patch(
            A,
            &ids[2],
            json!({ "status": "dropped", "reason": "decision: not needed" }),
        )
        .await;
    assert!(s.is_success(), "{dropped}");
    assert!(dropped.get("rank").is_none(), "{dropped}");
    let (_, reopened) = t.patch(A, &ids[2], json!({ "status": "open" })).await;
    assert!(reopened.get("rank").is_none(), "{reopened}");

    // The call names each closed task and ranks nothing.
    let (s, code, v) = t
        .fail(
            "POST",
            "/v1/boards/factory/rank",
            Some(A),
            Some(json!({ "agent": A, "tasks": [ids[2], ids[0], ids[3]] })),
        )
        .await;
    assert_eq!((s, code.as_str()), (400, "invalid"), "{v}");
    assert!(v.to_string().contains(&ids[0]), "{v}");
    assert!(t.get_task(&ids[2]).await.get("rank").is_none());
    assert_eq!(t.get_task(&ids[3]).await["rank"], 3);
}

#[tokio::test]
async fn a_cut_search_continues_in_rank_order() {
    let t = setup().await;
    let ids = levels(&t).await;
    rank(&t, &[&ids[3], &ids[0]], false).await;
    let whole = listed(&t.ok("GET", "/v1/tasks?q=Ordered", None, None).await);
    assert_eq!(whole, picked(&ids, [1, 4, 3, 0, 2]));
    let mut paged: Vec<String> = Vec::new();
    while paged.len() < whole.len() {
        let after = paged
            .last()
            .map(|id| format!("&after={id}"))
            .unwrap_or_default();
        let path = format!("/v1/tasks?q=Ordered&limit=2{after}");
        let page = listed(&t.ok("GET", &path, None, None).await);
        assert!(!page.is_empty(), "{paged:?}");
        paged.extend(page);
    }
    assert_eq!(paged, whole);
}

#[tokio::test]
async fn review_moves_straight_to_open_and_clears_owner() {
    let t = setup().await;
    let judge = "t3:judge";
    t.register(C, Some(REPO), Some("main")).await;
    t.register(judge, Some(REPO), Some("main")).await;

    let id = task_in(&t, TaskStatus::Review).await;
    // A lease on the task in review stays until the task leaves for open.
    t.ok(
        "POST",
        "/v1/leases",
        Some(A),
        Some(json!({ "agent": A, "repo": REPO, "globs": ["src/ops.rs"], "task": id })),
    )
    .await;
    assert_eq!(
        t.count(&format!("SELECT COUNT(*) FROM leases WHERE task = '{id}'")),
        1
    );

    // An unrelated agent may not reopen A's task in review.
    let (s, v) = t.patch(B, &id, json!({ "status": "open" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert_eq!(t.get_task(&id).await["status"], "review");
    assert_eq!(t.get_task(&id).await["owner"], A);

    // The owner moves it straight from review to open in one PATCH.
    let (s, v) = t.patch(A, &id, json!({ "status": "open" })).await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["status"], "open", "{v}");
    assert_eq!(v["owner"], Value::Null, "{v}");
    assert_eq!(v["ready"], true, "{v}");
    // Leases for the task end and doing_since is cleared, as other moves to open do.
    assert_eq!(
        t.count(&format!("SELECT COUNT(*) FROM leases WHERE task = '{id}'")),
        0
    );
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM tasks WHERE id = '{id}' AND doing_since IS NULL"
        )),
        1
    );
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let moved = detail["history"].as_array().unwrap().last().unwrap();
    assert_eq!(moved["type"], "task_updated", "{moved}");
    assert_eq!(moved["payload"]["from"], "review", "{moved}");
    assert_eq!(moved["payload"]["to"], "open", "{moved}");
    assert_eq!(moved["payload"]["owner"], Value::Null, "{moved}");
    assert_eq!(moved["payload"]["previous_owner"], A, "{moved}");
    let fields = moved["payload"]["fields"].as_array().unwrap();
    assert!(fields.contains(&json!("status")), "{moved}");
    assert!(fields.contains(&json!("owner")), "{moved}");

    // A live review judge reopens a failed review straight to open without taking ownership.
    let judged = task_in(&t, TaskStatus::Review).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/factory/coordinator",
        Some(C),
        Some(json!({ "device": "mac", "agent": C })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/boards/factory/judges",
        Some(C),
        Some(json!({ "agent": judge, "kind": "review", "tasks": [judged] })),
    )
    .await;
    let (s, v) = t.patch(judge, &judged, json!({ "status": "open" })).await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["status"], "open", "{v}");
    assert_eq!(v["owner"], Value::Null, "{v}");
    assert_eq!(v["ready"], true, "{v}");

    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(stats["boards"][0]["reopened_after_review"], 2, "{stats}");
}

#[tokio::test]
async fn v2_create_rank_top_before_after_and_user_auto_rank() {
    let t = T::new();
    t.board("factory", &[]).await;
    t.register(A, None, None).await;

    // Agent-created tasks start unranked with `origin = "agent"` and `ready_at` populated.
    let t1 = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({ "board": "factory", "agent": A, "title": "First", "size": "s" })),
        )
        .await;
    assert_eq!(t1["origin"], "agent");
    assert_eq!(t1["size"], "s");
    assert!(t1.get("rank").is_none(), "{t1}");
    assert!(t1["ready_at"].is_string(), "{t1}");
    let t1_id = t1["id"].as_str().unwrap().to_owned();

    // `rank_top: true` places at rank 1.
    let t2 = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({ "board": "factory", "agent": A, "title": "Top", "rank_top": true })),
        )
        .await;
    assert_eq!(t2["rank"], 1);
    let t2_id = t2["id"].as_str().unwrap().to_owned();

    // Creating via user token without explicit rank defaults to `origin = "user"` and auto-places
    // at rank 1, shifting existing ranked tasks down cleanly!
    let bearer = format!("Bearer {}", t.user_token);
    let (status, t3) = t
        .send(
            "POST",
            "/v1/tasks",
            &[("authorization", bearer.as_str()), ("x-board-agent", A)],
            Some(json!({ "board": "factory", "agent": A, "title": "User asked" })),
        )
        .await;
    assert_eq!(status.as_u16(), 200, "{t3}");
    assert_eq!(t3["origin"], "user");
    assert_eq!(t3["rank"], 1);
    assert_eq!(t.get_task(&t2_id).await["rank"], 2);
    let t3_id = t3["id"].as_str().unwrap().to_owned();

    // `before` places directly ahead of anchor and shifts anchor + lower ranks down.
    let t4 = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({ "board": "factory", "agent": A, "title": "Before t2", "before": t2_id })),
        )
        .await;
    assert_eq!(t4["rank"], 2);
    assert_eq!(t.get_task(&t3_id).await["rank"], 1);
    assert_eq!(t.get_task(&t2_id).await["rank"], 3);

    // `after` on update moves an unranked task directly after anchor.
    let (status, moved) = t.patch(A, &t1_id, json!({ "after": t3_id })).await;
    assert_eq!(status, 200, "{moved}");
    assert_eq!(moved["rank"], 2);
    assert_eq!(t.get_task(&t3_id).await["rank"], 1);
    assert_eq!(t.get_task(&t2_id).await["rank"], 4);

    // No-op `after` when already in place must NOT shift siblings or emit events.
    let seq_before_noop = t.count("SELECT COALESCE(MAX(seq), 0) FROM events");
    let (status, noop_moved) = t.patch(A, &t1_id, json!({ "after": t3_id })).await;
    assert_eq!(status, 200, "{noop_moved}");
    assert_eq!(noop_moved["rank"], 2);
    assert_eq!(t.get_task(&t2_id).await["rank"], 4);
    assert_eq!(
        t.count("SELECT COALESCE(MAX(seq), 0) FROM events"),
        seq_before_noop
    );

    // Mutually exclusive rank placement options return 400 invalid.
    let (code, err, _) = t
        .fail(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "factory",
                "agent": A,
                "title": "Bad",
                "rank_top": true,
                "after": t3_id
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (400, "invalid"));
}

#[tokio::test]
async fn v2_icebox_cool_revive_and_feedback_auto_revive() {
    let t = T::new();
    t.board("factory", &[]).await;
    t.register(A, None, None).await;
    let id = t.task(A, "factory", "Cold candidate").await;

    // Cool into Icebox: excluded from ready and default `GET /v1/tasks`, included in `icebox=true`.
    let (s, cooled) = t.patch(A, &id, json!({ "cooled": true })).await;
    assert_eq!(s, 200, "{cooled}");
    assert!(cooled["cooled_at"].is_string(), "{cooled}");
    assert_eq!(cooled["ready"], false);
    assert_eq!(
        t.ok("GET", "/v1/tasks?board=factory", None, None).await,
        json!([])
    );
    assert_eq!(
        t.ok("GET", "/v1/tasks?board=factory&ready=true", None, None)
            .await,
        json!([])
    );
    let icebox = t
        .ok("GET", "/v1/tasks?board=factory&icebox=true", None, None)
        .await;
    assert_eq!(icebox.as_array().unwrap().len(), 1, "{icebox}");
    assert_eq!(icebox[0]["id"], id);

    // Explicit revive clears `cooled_at` and stamps a fresh `ready_at`.
    t.advance(TimeDelta::hours(4));
    let expected_ready = super::iso(t.state.now());
    let (s, revived) = t.patch(A, &id, json!({ "cooled": false })).await;
    assert_eq!(s, 200, "{revived}");
    assert!(revived.get("cooled_at").is_none(), "{revived}");
    assert_eq!(revived["ready"], true);
    assert_eq!(revived["ready_at"], expected_ready);

    // Cool again, then route a feedback item to it -> auto-revives with audit event!
    assert_eq!(t.patch(A, &id, json!({ "cooled": true })).await.0, 200);
    t.advance(TimeDelta::hours(2));
    let fb = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({ "about": "board", "text": "Hit the same bug again" })),
        )
        .await;
    let fb_id = fb["task"]["id"].as_str().unwrap().to_owned();
    assert_eq!(fb["task"]["origin"], "feedback");
    t.ok(
        "POST",
        &format!("/v1/feedback/{fb_id}/resolve"),
        Some(A),
        Some(json!({ "kind": "routed", "task": id })),
    )
    .await;
    let after_route = t.get_task(&id).await;
    assert!(after_route.get("cooled_at").is_none(), "{after_route}");
    assert_eq!(after_route["ready"], true);
    assert_eq!(after_route["report_count"], 1, "{after_route}");

    // Cool again, then file a repeat report with the same signature -> auto-revives the routed
    // target task AND increments `report_count`!
    assert_eq!(t.patch(A, &id, json!({ "cooled": true })).await.0, 200);
    t.advance(TimeDelta::hours(1));
    t.register(B, None, None).await;
    t.ok(
        "POST",
        "/v1/feedback",
        Some(B),
        Some(json!({ "about": "board", "text": "Hit the same bug again" })),
    )
    .await;
    let after_repeat = t.get_task(&id).await;
    assert!(after_repeat.get("cooled_at").is_none(), "{after_repeat}");
    assert_eq!(after_repeat["ready"], true);
    assert_eq!(after_repeat["report_count"], 2, "{after_repeat}");

    // Past `not_before` does NOT rewind `ready_at` on revive, and resolving a cooled feedback item
    // clears `cooled_at` so it leaves the Icebox and shows up in `closed=true`.
    let past_nb_at = t.state.now() + TimeDelta::hours(1);
    let nb_id = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Scheduled then cooled", "not_before": super::iso(past_nb_at) }),
        )
        .await;
    t.advance(TimeDelta::hours(2));
    assert_eq!(t.patch(A, &nb_id, json!({ "cooled": true })).await.0, 200);
    t.advance(TimeDelta::hours(3));
    let expected_revive = super::iso(t.state.now());
    let (s, nb_revived) = t.patch(A, &nb_id, json!({ "cooled": false })).await;
    assert_eq!(s, 200, "{nb_revived}");
    assert_eq!(nb_revived["ready_at"], expected_revive);

    let fb2 = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({ "about": "other-tool", "text": "Cooled then resolved" })),
        )
        .await;
    let fb2_id = fb2["task"]["id"].as_str().unwrap().to_owned();
    assert_eq!(t.patch(A, &fb2_id, json!({ "cooled": true })).await.0, 200);
    t.ok(
        "POST",
        &format!("/v1/feedback/{fb2_id}/resolve"),
        Some(A),
        Some(json!({ "kind": "declined", "reason": "by design" })),
    )
    .await;
    assert_eq!(
        t.ok(
            "GET",
            "/v1/tasks?board=board-feedback&icebox=true",
            None,
            None
        )
        .await,
        json!([])
    );

    // Completing a blocker of a dependent with future `not_before` sets `ready_at = not_before`.
    let blk = t.task(A, "factory", "Blocker").await;
    let future_nb = t.state.now() + TimeDelta::hours(5);
    let dep = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Waiting on blocker and not_before",
                "blockers": [blk],
                "not_before": super::iso(future_nb)
            }),
        )
        .await;
    assert_eq!(t.claim(A, &blk).await.0, 200);
    assert_eq!(t.done(A, &blk, check(0)).await.0.as_u16(), 200);
    assert_eq!(t.get_task(&dep).await["ready_at"], super::iso(future_nb));
}

#[tokio::test]
async fn v2_effective_priority_inherits_from_dependents_and_clears_when_cooled_or_done() {
    let t = T::new();
    t.board("factory", &[]).await;
    t.register(A, None, None).await;

    let blocker = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "P3 foundation", "priority": "p3" }),
        )
        .await;
    assert_eq!(t.get_task(&blocker).await["effective_priority"], "p3");

    let dep = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "P1 urgent feature",
                "priority": "p1",
                "blockers": [blocker]
            }),
        )
        .await;
    assert_eq!(t.get_task(&blocker).await["effective_priority"], "p1");

    // Cooling the P1 dependent into Icebox removes its priority inheritance.
    assert_eq!(t.patch(A, &dep, json!({ "cooled": true })).await.0, 200);
    assert_eq!(t.get_task(&blocker).await["effective_priority"], "p3");

    // Reviving restores inheritance.
    assert_eq!(t.patch(A, &dep, json!({ "cooled": false })).await.0, 200);
    assert_eq!(t.get_task(&blocker).await["effective_priority"], "p1");
}

#[tokio::test]
async fn codel_icebox_sweeper_cools_only_eligible_30d_idle_agent_p3_tasks_and_respects_all_exemptions()
 {
    let t = T::new();
    t.board("factory", &[]).await;
    t.register(A, None, None).await;
    t.register(B, None, None).await;

    // 1. Eligible target: open, unranked, p3, origin=agent, untouched for 30 days.
    let eligible = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Stale agent p3 idea",
                "priority": "p3",
                "origin": "agent"
            }),
        )
        .await;

    // 2. Exemptions that MUST NEVER be cooled:
    let exempt_p1 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "P1 task", "priority": "p1", "origin": "agent" }),
        )
        .await;
    let exempt_p2 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "P2 task", "priority": "p2", "origin": "agent" }),
        )
        .await;
    let exempt_user = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "User p3", "priority": "p3", "origin": "user" }),
        )
        .await;
    // Clear rank on `exempt_user` (user origin auto-pins rank=1) to isolate the `origin=user` exemption.
    assert_eq!(
        t.patch(A, &exempt_user, json!({ "rank": null })).await.0,
        200
    );
    let exempt_feedback = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Feedback p3",
                "priority": "p3",
                "origin": "feedback"
            }),
        )
        .await;
    let exempt_ranked = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Ranked p3",
                "priority": "p3",
                "origin": "agent",
                "rank": 1
            }),
        )
        .await;
    let exempt_blocker = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Blocker p3",
                "priority": "p3",
                "origin": "agent"
            }),
        )
        .await;
    let _dependent = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Depends on blocker",
                "priority": "p2",
                "blockers": [exempt_blocker]
            }),
        )
        .await;
    let future_nb = t.state.now() + TimeDelta::days(45);
    let exempt_not_before = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Future scheduled p3",
                "priority": "p3",
                "origin": "agent",
                "not_before": super::iso(future_nb)
            }),
        )
        .await;
    let exempt_noted = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Recently noted p3",
                "priority": "p3",
                "origin": "agent"
            }),
        )
        .await;

    // Advance 20 days and add a note on `exempt_noted` -> it has activity within 30d at day 30.
    t.advance(TimeDelta::days(20));
    t.ok(
        "POST",
        &format!("/v1/tasks/{exempt_noted}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "note", "text": "Still relevant" })),
    )
    .await;

    // At day 29 (< 30d): NOTHING is cooled yet.
    t.advance(TimeDelta::days(9));
    let cooled_29 = t
        .state
        .write(crate::ops::tasks::sweep_icebox)
        .await
        .unwrap();
    assert_eq!(cooled_29, 0, "must not cool before 30 days");

    // At day 30: ONLY `eligible` is cooled, with Trail Rule `ttl_cooled` event!
    t.advance(TimeDelta::days(1));
    let cooled_30 = t
        .state
        .write(crate::ops::tasks::sweep_icebox)
        .await
        .unwrap();
    assert_eq!(cooled_30, 1, "only the eligible p3 agent task should cool");

    let cooled_task = t.get_task(&eligible).await;
    assert!(cooled_task["cooled_at"].is_string(), "{cooled_task}");
    assert_eq!(cooled_task["ready"], false, "{cooled_task}");
    let detail = t
        .ok("GET", &format!("/v1/tasks/{eligible}"), None, None)
        .await;
    assert!(
        detail["history"].as_array().unwrap().iter().any(|e| {
            e["actor"] == "server"
                && e["payload"]["reason"] == "ttl_cooled"
                && e["payload"]["cause"] == "ttl_cooled"
        }),
        "Trail Rule ttl_cooled event must record reason=ttl_cooled: {detail}"
    );

    // Every exempt task remains warm (uncooled)!
    for id in [
        &exempt_p1,
        &exempt_p2,
        &exempt_user,
        &exempt_feedback,
        &exempt_ranked,
        &exempt_blocker,
        &exempt_not_before,
        &exempt_noted,
    ] {
        let task = t.get_task(id).await;
        assert!(
            task.get("cooled_at").is_none() || task["cooled_at"].is_null(),
            "exempt task {id} must never be cooled: {task}"
        );
    }

    // Re-running sweep immediately is idempotent (0 newly cooled).
    assert_eq!(
        t.state
            .write(crate::ops::tasks::sweep_icebox)
            .await
            .unwrap(),
        0
    );

    // Paused boards must never have tasks auto-cooled during a pause.
    t.board("paused-b", &[]).await;
    let paused_task = t
        .task_with(
            A,
            json!({
                "board": "paused-b",
                "title": "Paused board p3 task",
                "priority": "p3",
                "origin": "agent"
            }),
        )
        .await;
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/boards/paused-b",
            Some(json!({ "status": "paused" }))
        )
        .await
        .0
        .as_u16(),
        200
    );
    t.advance(TimeDelta::days(35));
    let _ = t
        .state
        .write(crate::ops::tasks::sweep_icebox)
        .await
        .unwrap();
    let paused_after = t.get_task(&paused_task).await;
    assert!(
        paused_after.get("cooled_at").is_none() || paused_after["cooled_at"].is_null(),
        "paused board task must never be auto-cooled: {paused_after}"
    );

    // Auto-revival: fresh feedback matching `eligible`'s signal key revives it from Icebox!
    let sig_task = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Stale signal task",
                "body": "Tracks signal:invalid:iceboxrevive01",
                "priority": "p3",
                "origin": "agent"
            }),
        )
        .await;
    t.advance(TimeDelta::days(30));
    let cooled_again = t
        .state
        .write(crate::ops::tasks::sweep_icebox)
        .await
        .unwrap();
    assert!(cooled_again >= 1);
    assert!(t.get_task(&sig_task).await["cooled_at"].is_string());

    t.ok(
        "POST",
        "/v1/feedback",
        Some(B),
        Some(json!({
            "about": "board",
            "signature": "signal:invalid:iceboxrevive01",
            "text": "Fresh signal revives cooled task\ndetails"
        })),
    )
    .await;
    let revived = t.get_task(&sig_task).await;
    assert!(
        revived.get("cooled_at").is_none() || revived["cooled_at"].is_null(),
        "Icebox task must revive on fresh feedback: {revived}"
    );
}

#[tokio::test]
async fn approved_take_transfers_blocked_or_idle_task_and_guards_active_owners() {
    const REPO: &str = "github.com/acme/app";
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;
    let id = t.task(A, "factory", "Deploy storage update").await;
    assert!(t.claim(A, &id).await.0.is_success());
    t.ok(
        "POST",
        "/v1/leases",
        Some(A),
        Some(json!({ "agent": A, "repo": REPO, "globs": ["docs/**"], "task": id })),
    )
    .await;

    let path = format!("/v1/tasks/{id}/approved-take");
    let user_bearer = format!("Bearer {}", t.user_token);

    // Regular device token gets 403 forbidden naming `board approved take`.
    let (s, v) = t
        .call("POST", &path, Some(B), Some(json!({ "said": "take it" })))
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("board approved take"),
        "{v}"
    );

    // Missing/unknown agent and invalid body are rejected.
    let (s, v) = t
        .as_user("POST", &path, Some(json!({ "said": "take it" })))
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", "t3:ghost"),
            ],
            Some(json!({ "said": "take it" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (404, Some("not_found")));
    for bad in [
        json!({ "said": "  " }),
        json!({ "said": "take it", "extra": 1 }),
    ] {
        let (s, v) = t
            .send(
                "POST",
                &path,
                &[
                    ("authorization", user_bearer.as_str()),
                    ("x-board-agent", B),
                ],
                Some(bad),
            )
            .await;
        assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
    }

    // Non-blocked task whose non-stale owner is actively `working` is refused (409).
    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "finish it now" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );

    // Park task in blocked with an open ask: approved-take refuses until ask is answered.
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": id, "kind": "action",
                "question": "Wake the host?",
            })),
        )
        .await;
    let ask_id = ask["id"].as_i64().unwrap();
    assert!(
        t.patch(
            A,
            &id,
            json!({ "status": "blocked", "blocked_reason": "host asleep" })
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "unblock and finish" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("board approved answer"),
        "{v}"
    );

    // Answer the ask via approved endpoint, then take the blocked task (even while A is non-stale).
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/asks/{ask_id}/approved"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "unblock and finish", "answer": "Host awake" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");

    let (s, taken) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "unblock and finish" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{taken}");
    assert_eq!(taken["owner"], B);
    assert_eq!(taken["status"], "doing");
    assert!(taken["blocked_reason"].is_null());

    // Previous owner's leases on the task were released and recorded in the event trail.
    assert_eq!(t.count("SELECT COUNT(*) FROM leases"), 0);
    let events = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let lease_rel = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "lease_released")
        .expect("lease_released event should be emitted");
    assert_eq!(lease_rel["actor"], B);
    assert_eq!(lease_rel["payload"]["agent"], A);
    assert_eq!(lease_rel["payload"]["glob"], "docs/**");

    // Event records approved="said" and stats do NOT count it as tasks_taken_stale.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let ev = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_taken")
        .unwrap();
    assert_eq!(ev["actor"], B);
    assert_eq!(ev["payload"]["from"], A);
    assert_eq!(ev["payload"]["from_status"], "blocked");
    assert_eq!(ev["payload"]["status"], "doing");
    assert_eq!(ev["payload"]["approved"], "said");
    assert_eq!(ev["payload"]["said"], "unblock and finish");
    assert_eq!(ev["payload"]["device"], "phone");

    let stats = t.ok("GET", "/v1/stats?days=7", None, None).await;
    assert_eq!(stats["tasks_taken_stale"], 0, "{stats}");

    // When B finishes the task, approved-take refuses a closed task.
    assert!(t.done(B, &id, check(0)).await.0.is_success());
    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "take done task" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition"))
    );

    // An idle owner's doing task can be taken cleanly.
    let second = t.task(A, "factory", "Second task").await;
    assert!(t.claim(A, &second).await.0.is_success());
    t.ok(
        "POST",
        &format!("/v1/agents/{A}/state"),
        Some(A),
        Some(json!({ "state": "idle" })),
    )
    .await;
    let (s, taken2) = t
        .send(
            "POST",
            &format!("/v1/tasks/{second}/approved-take"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "take over from idle worker" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{taken2}");
    assert_eq!(taken2["owner"], B);
    assert_eq!(taken2["status"], "doing");

    // Unaccepted proposal is refused.
    let prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: widen something",
                "body": "Proposal: details here",
            }),
        )
        .await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop}/approved-take"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "take proposal" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition"))
    );

    // Doing-limit check: B already has `second` in doing, so taking an unowned open task fails
    // with 409; once B finishes `second`, taking an unowned open task succeeds.
    let unowned = t.task(A, "factory", "Unowned open task").await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{unowned}/approved-take"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "take unowned" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused"))
    );
    assert!(t.done(B, &second, check(0)).await.0.is_success());

    // Undone blockers and future `not_before` are refused.
    let blocked_by = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Waiting on unowned",
                "blockers": [unowned],
            }),
        )
        .await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{blocked_by}/approved-take"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "take blocked_by" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition"))
    );
    let future = super::iso(super::start() + TimeDelta::hours(2));
    let scheduled = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Scheduled later",
                "not_before": future,
            }),
        )
        .await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{scheduled}/approved-take"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "take scheduled" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition"))
    );

    // Live managed run on an open task blocks approved-take with 409 naming `board run cancel`.
    let run_resp = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "kind": "worker",
                "origin": "managed",
                "board": "factory",
                "task_id": unowned,
                "device": "mac",
                "runner": "t3",
                "state": "queued",
            })),
        )
        .await;
    let run_id = run_resp["id"].as_str().unwrap().to_owned();
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{unowned}/approved-take"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "take while managed run queued" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("board run cancel"),
        "{v}"
    );
    // Cancel the queued run, then taking the unowned open task succeeds (from == null).
    let (s, _) = t
        .as_user(
            "POST",
            &format!("/v1/runs/{run_id}/cancel"),
            Some(json!({})),
        )
        .await;
    assert_eq!(s.as_u16(), 200);
    let (s, taken_unowned) = t
        .send(
            "POST",
            &format!("/v1/tasks/{unowned}/approved-take"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "take unowned now" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{taken_unowned}");
    assert_eq!(taken_unowned["owner"], B);
    assert!(t.done(B, &unowned, check(0)).await.0.is_success());

    // An idle owner with an active delegated child thread still guards a non-blocked task;
    // once stale, approved-take succeeds even on a running owner.
    const CHILD: &str = "t3:child";
    t.ok(
        "POST",
        "/v1/agents",
        Some(CHILD),
        Some(json!({
            "id": CHILD, "runtime": "claude", "device": "mac", "role": "worker",
            "repo": REPO, "native_ids": { "t3_thread": "child", "t3_parent": &A[3..] },
        })),
    )
    .await;
    let delegated = t.task(A, "factory", "Delegated task").await;
    assert!(t.claim(A, &delegated).await.0.is_success());
    t.ok(
        "POST",
        &format!("/v1/agents/{A}/state"),
        Some(A),
        Some(json!({ "state": "idle" })),
    )
    .await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{delegated}/approved-take"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "take despite active delegate" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    // Advance past stale timeout so owner becomes stale -> approved-take succeeds.
    t.advance(TimeDelta::hours(25));
    t.register(B, Some(REPO), None).await;
    let (s, taken_stale) = t
        .send(
            "POST",
            &format!("/v1/tasks/{delegated}/approved-take"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", B),
            ],
            Some(json!({ "said": "take stale task" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{taken_stale}");
    assert_eq!(taken_stale["owner"], B);
}

#[tokio::test]
async fn approved_accept_promotes_proposals_with_user_login_and_atomic_claim() {
    const REPO: &str = "github.com/acme/app";
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;

    let user_bearer = format!("Bearer {}", t.user_token);

    let prop1 = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: add approved accept",
                "body": "Proposal: add user-approved promote route",
                "priority": "p2",
            }),
        )
        .await;
    let path1 = format!("/v1/tasks/{prop1}/approved-accept");

    // Claiming an unaccepted proposal refuses with 400 invalid_transition naming `board approved accept`.
    let (s, v) = t.claim(A, &prop1).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains(&format!("board approved accept {prop1}")),
        "{v}"
    );

    // Non-user device token is refused with 403 forbidden naming `board approved accept`.
    let (s, v) = t
        .call("POST", &path1, Some(A), Some(json!({ "said": "do it" })))
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("board approved accept"),
        "{v}"
    );
    assert_eq!(t.get_task(&prop1).await["auto"], false);

    // Missing/unknown agent and invalid/unknown fields are rejected.
    let (s, v) = t
        .as_user("POST", &path1, Some(json!({ "said": "do it" })))
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
    let (s, v) = t
        .send(
            "POST",
            &path1,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", "t3:ghost"),
            ],
            Some(json!({ "said": "do it" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (404, Some("not_found")));
    let too_long = "x".repeat(board_proto::APPROVAL_SAID_CHARS_MAX + 1);
    for bad in [
        json!({ "said": "   " }),
        json!({ "said": too_long }),
        json!({ "said": "do it", "extra": 1 }),
    ] {
        let (s, v) = t
            .send(
                "POST",
                &path1,
                &[
                    ("authorization", user_bearer.as_str()),
                    ("x-board-agent", A),
                ],
                Some(bad),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid")),
            "{v}"
        );
    }

    // Non-proposal open task, closed proposal, parked proposal, and feedback item are refused (400).
    let ordinary = t.task(A, "factory", "Ordinary task").await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{ordinary}/approved-accept"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "promote ordinary" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );

    let dropped_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: closed",
                "body": "Proposal: will be dropped",
            }),
        )
        .await;
    assert!(
        t.patch(
            A,
            &dropped_prop,
            json!({ "status": "dropped", "reason": "obsolete" })
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{dropped_prop}/approved-accept"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "accept closed" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );

    let blocked_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: blocked",
                "body": "Proposal: parked in blocked",
            }),
        )
        .await;
    assert!(
        t.patch(
            A,
            &blocked_prop,
            json!({ "status": "blocked", "blocked_reason": "waiting" })
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{blocked_prop}/approved-accept"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "accept blocked" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );

    // Seed two ranked P1 tasks so we can verify `rank_top` shifts them down cleanly.
    let p1_a = t
        .task_with(
            B,
            json!({ "board": "factory", "title": "P1 first", "priority": "p1", "rank": 1 }),
        )
        .await;
    let p1_b = t
        .task_with(
            B,
            json!({ "board": "factory", "title": "P1 second", "priority": "p1", "rank": 2 }),
        )
        .await;

    // Happy path 1: original proposer A promotes prop1 to P1 + rank_top (without claim).
    let (s, promoted) = t
        .send(
            "POST",
            &path1,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "promote it to p1 at the top",
                "priority": "p1",
                "rank_top": true,
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{promoted}");
    assert_eq!(promoted["auto"], true);
    assert_eq!(promoted["proposal"], false);
    assert_eq!(promoted["ready"], true);
    assert_eq!(promoted["status"], "open");
    assert_eq!(promoted["priority"], "p1");
    assert_eq!(promoted["rank"], 1);
    assert!(promoted["owner"].is_null());
    assert_eq!(t.get_task(&p1_a).await["rank"], 2);
    assert_eq!(t.get_task(&p1_b).await["rank"], 3);

    // Immutable audit event records actor, approved="said", said, device, priority, rank.
    let events = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let ev = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_updated" && e["task"] == prop1)
        .expect("task_updated audit event");
    assert_eq!(ev["actor"], A);
    assert_eq!(ev["payload"]["approved"], "said");
    assert_eq!(ev["payload"]["said"], "promote it to p1 at the top");
    assert_eq!(ev["payload"]["device"], "phone");
    assert_eq!(ev["payload"]["auto"], true);
    assert_eq!(ev["payload"]["priority"], "p1");
    assert_eq!(ev["payload"]["rank"], 1);

    // Re-accepting an already-accepted open proposal without claim succeeds idempotently,
    // preserving version/ready_at while recording the Trail Rule audit event.
    let version_before = promoted["version"].as_i64().unwrap();
    let ready_at_before = promoted["ready_at"].clone();
    let (s, reaccepted) = t
        .send(
            "POST",
            &path1,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "accept again" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{reaccepted}");
    assert_eq!(reaccepted["auto"], true);
    assert_eq!(reaccepted["status"], "open");
    assert_eq!(reaccepted["version"], version_before);
    assert_eq!(reaccepted["ready_at"], ready_at_before);
    let events = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let re_ev = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_updated" && e["task"] == prop1)
        .expect("idempotent task_updated audit event");
    assert_eq!(re_ev["payload"]["approved"], "said");
    assert_eq!(re_ev["payload"]["said"], "accept again");
    assert_eq!(re_ev["payload"]["already_accepted"], true);
    assert_eq!(re_ev["payload"]["fields"], json!([]));

    // Atomic claim rollback checks: every failed claim check leaves auto=false, priority, and
    // sibling ranks completely untouched.
    // 1. Doing limit (409 claim_refused)
    assert!(t.claim(A, &ordinary).await.0.is_success());
    let prop_limit = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: doing limit rollback",
                "body": "Proposal: test doing limit rollback",
                "priority": "p2",
            }),
        )
        .await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_limit}/approved-accept"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "fix this right now",
                "priority": "p1",
                "rank_top": true,
                "claim": true,
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let unchanged = t.get_task(&prop_limit).await;
    assert_eq!(unchanged["auto"], false);
    assert_eq!(unchanged["proposal"], true);
    assert_eq!(unchanged["priority"], "p2");
    assert!(unchanged["rank"].is_null());
    assert_eq!(unchanged["status"], "open");
    assert_eq!(t.get_task(&prop1).await["rank"], 1);
    assert_eq!(t.get_task(&p1_a).await["rank"], 2);
    assert!(t.done(A, &ordinary, check(0)).await.0.is_success());

    // 2. Undone blocker (400 invalid_transition)
    let prop_blocked = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: blocked rollback",
                "body": "Proposal: waits on p1_a",
                "priority": "p2",
                "blockers": [p1_a],
            }),
        )
        .await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_blocked}/approved-accept"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "fix blocked one",
                "priority": "p1",
                "rank_top": true,
                "claim": true,
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let unchanged = t.get_task(&prop_blocked).await;
    assert_eq!(unchanged["auto"], false);
    assert_eq!(unchanged["priority"], "p2");
    assert!(unchanged["rank"].is_null());
    assert_eq!(unchanged["status"], "open");

    // 3. Future `not_before` (400 invalid_transition)
    let future = super::iso(super::start() + TimeDelta::hours(2));
    let prop_future = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: scheduled rollback",
                "body": "Proposal: scheduled later",
                "priority": "p2",
                "not_before": future,
            }),
        )
        .await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_future}/approved-accept"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "fix scheduled one",
                "priority": "p1",
                "claim": true,
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let unchanged = t.get_task(&prop_future).await;
    assert_eq!(unchanged["auto"], false);
    assert_eq!(unchanged["priority"], "p2");
    assert_eq!(unchanged["status"], "open");

    // 4. Open ask (400 invalid_transition)
    let prop_ask = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: ask rollback",
                "body": "Proposal: has open ask",
                "priority": "p2",
            }),
        )
        .await;
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "agent": A,
            "board": "factory",
            "task": prop_ask,
            "kind": "decision",
            "question": "Which color?",
        })),
    )
    .await;
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_ask}/approved-accept"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "fix ask one",
                "priority": "p1",
                "claim": true,
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("board approved answer"),
        "{v}"
    );
    let unchanged = t.get_task(&prop_ask).await;
    assert_eq!(unchanged["auto"], false);
    assert_eq!(unchanged["priority"], "p2");
    assert_eq!(unchanged["status"], "open");

    // 5. Live owner on an open proposal (409 claim_refused)
    let prop_owned = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: owned rollback",
                "body": "Proposal: somehow owned by live B",
                "priority": "p2",
            }),
        )
        .await;
    t.exec(&format!(
        "UPDATE tasks SET owner = '{B}' WHERE id = '{prop_owned}'"
    ));
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_owned}/approved-accept"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "fix owned one",
                "priority": "p1",
                "claim": true,
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let unchanged = t.get_task(&prop_owned).await;
    assert_eq!(unchanged["auto"], false);
    assert_eq!(unchanged["priority"], "p2");
    assert_eq!(unchanged["status"], "open");
    assert_eq!(unchanged["owner"], B);

    // Happy path 2: proposer self-accept + rank_top + atomic claim succeeds cleanly!
    let (s, claimed) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_limit}/approved-accept"),
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "just fix it now",
                "priority": "p1",
                "rank_top": true,
                "claim": true,
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{claimed}");
    assert_eq!(claimed["auto"], true);
    assert_eq!(claimed["proposal"], false);
    assert_eq!(claimed["status"], "doing");
    assert_eq!(claimed["owner"], A);
    assert_eq!(claimed["priority"], "p1");
    assert_eq!(claimed["rank"], 1);
    assert_eq!(t.get_task(&prop1).await["rank"], 2);

    let events = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let updated_ev = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_updated" && e["task"] == prop_limit)
        .expect("task_updated audit event for claimed accept");
    assert_eq!(updated_ev["actor"], A);
    assert_eq!(updated_ev["payload"]["approved"], "said");
    assert_eq!(updated_ev["payload"]["said"], "just fix it now");
    assert_eq!(updated_ev["payload"]["device"], "phone");
    assert_eq!(updated_ev["payload"]["claimed"], true);
    let claimed_ev = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_claimed" && e["task"] == prop_limit)
        .expect("task_claimed audit event for claimed accept");
    assert_eq!(claimed_ev["actor"], A);
    assert_eq!(claimed_ev["payload"]["approved"], "said");
    assert_eq!(claimed_ev["payload"]["said"], "just fix it now");
    assert_eq!(claimed_ev["payload"]["device"], "phone");
}

#[tokio::test]
async fn approved_accept_handles_already_accepted_and_title_proposals_and_rejects_invalid_states() {
    const REPO: &str = "github.com/acme/app";
    let t = T::new();
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    t.board("factory", &[REPO]).await;
    let user_bearer = format!("Bearer {}", t.user_token);
    let headers_a = [
        ("authorization", user_bearer.as_str()),
        ("x-board-agent", A),
    ];
    let headers_b = [
        ("authorization", user_bearer.as_str()),
        ("x-board-agent", B),
    ];

    // 1. Already-accepted open proposal (`auto=true`, accepted by a verdict judge) with --claim
    //    succeeds and claims the task atomically (regression for board-feedback-1745).
    let prop_accepted_claim = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: already accepted before approved accept --claim",
                "body": "Proposal: race between verdict judge and board approved accept --claim",
                "priority": "p2",
            }),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop_accepted_claim}/notes"),
        Some(B),
        Some(json!({ "agent": B, "kind": "decision", "text": "verdict: accept" })),
    )
    .await;
    assert!(
        t.patch(B, &prop_accepted_claim, json!({ "auto": true }))
            .await
            .0
            .is_success()
    );
    let p1_sibling = t
        .task_with(
            B,
            json!({ "board": "factory", "title": "P1 sibling", "priority": "p1", "rank": 1 }),
        )
        .await;

    // 1a. While A holds a doing task, --claim on the already-accepted proposal refuses atomically
    //     (409 claim_refused, records refusal, and leaves priority/rank/sibling untouched).
    let blocker_doing = t.task(A, "factory", "A busy doing task").await;
    assert!(t.claim(A, &blocker_doing).await.0.is_success());
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_accepted_claim}/approved-accept"),
            &headers_a,
            Some(json!({
                "said": "go ahead and fix it now",
                "priority": "p1",
                "rank_top": true,
                "claim": true,
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let unchanged = t.get_task(&prop_accepted_claim).await;
    assert_eq!(unchanged["status"], "open");
    assert_eq!(unchanged["auto"], true);
    assert_eq!(unchanged["priority"], "p2");
    assert!(unchanged["rank"].is_null());
    assert_eq!(t.get_task(&p1_sibling).await["rank"], 1);
    let refusal_count: i64 = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            Ok(cx.db.query_row(
                "SELECT COUNT(*) FROM claim_refusals WHERE task = ?1 AND agent = ?2 AND kind = 'refused'",
                rusqlite::params![prop_accepted_claim.as_str(), A],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(refusal_count, 1);
    assert!(t.done(A, &blocker_doing, check(0)).await.0.is_success());

    // 1b. Without --claim, applying priority + rank_top on an already-accepted open proposal
    //     succeeds, preserves ready_at, and records already_accepted=true without "auto" in fields.
    let ready_at_before = t.get_task(&prop_accepted_claim).await["ready_at"].clone();
    t.advance(TimeDelta::minutes(5));
    let (s, promoted) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_accepted_claim}/approved-accept"),
            &headers_a,
            Some(json!({
                "said": "make it p1 at top",
                "priority": "p1",
                "rank_top": true,
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{promoted}");
    assert_eq!(promoted["status"], "open");
    assert_eq!(promoted["auto"], true);
    assert_eq!(promoted["priority"], "p1");
    assert_eq!(promoted["rank"], 1);
    assert_eq!(promoted["ready_at"], ready_at_before);
    assert_eq!(t.get_task(&p1_sibling).await["rank"], 2);
    let events = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let upd_ev = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_updated" && e["task"] == prop_accepted_claim)
        .expect("task_updated for already-accepted priority/rank update");
    assert_eq!(upd_ev["payload"]["already_accepted"], true);
    assert_eq!(upd_ev["payload"]["fields"], json!(["priority", "rank"]));
    assert_eq!(upd_ev["payload"]["approved"], "said");

    // 1c. Now --claim on the already-accepted open proposal succeeds and claims it into doing.
    let (s, claimed) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_accepted_claim}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "please claim and fix it", "claim": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{claimed}");
    assert_eq!(claimed["status"], "doing");
    assert_eq!(claimed["owner"], A);
    assert_eq!(claimed["auto"], true);
    let events = t
        .ok("GET", "/v1/events?since=0&limit=1000", None, None)
        .await;
    let claimed_ev = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_claimed" && e["task"] == prop_accepted_claim)
        .expect("task_claimed for already-accepted claim");
    assert_eq!(claimed_ev["payload"]["already_accepted"], true);
    assert_eq!(claimed_ev["payload"]["approved"], "said");
    assert_eq!(claimed_ev["payload"]["said"], "please claim and fix it");

    // 2. Non-open states of an already-accepted task are rejected with 400 invalid_transition:
    //    - doing (owned by caller A)
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_accepted_claim}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept while doing by self", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["next"].as_str().unwrap_or("").contains("already own"),
        "{v}"
    );

    //    - doing (owned by another agent A, called by B)
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_accepted_claim}/approved-accept"),
            &headers_b,
            Some(json!({ "said": "accept while doing by other", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("board approved take"),
        "{v}"
    );

    //    - review (already accepted)
    assert!(
        t.patch(A, &prop_accepted_claim, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_accepted_claim}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept while in review", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );

    //    - blocked (already accepted)
    assert!(
        t.patch(
            A,
            &prop_accepted_claim,
            json!({ "status": "blocked", "blocked_reason": "waiting on review" }),
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_accepted_claim}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept while blocked", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );

    //    - done (closed, already accepted)
    assert!(
        t.patch(A, &prop_accepted_claim, json!({ "status": "open" }),)
            .await
            .0
            .is_success()
    );
    assert!(t.claim(A, &prop_accepted_claim).await.0.is_success());
    assert!(
        t.done(A, &prop_accepted_claim, check(0))
            .await
            .0
            .is_success()
    );
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_accepted_claim}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept closed done", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );

    //    - dropped (closed, already accepted)
    let dropped_accepted = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: accepted then dropped",
                "body": "Proposal: will be accepted then dropped",
            }),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{dropped_accepted}/notes"),
        Some(B),
        Some(json!({ "agent": B, "kind": "decision", "text": "verdict: accept" })),
    )
    .await;
    assert!(
        t.patch(B, &dropped_accepted, json!({ "auto": true }))
            .await
            .0
            .is_success()
    );
    assert!(
        t.patch(
            B,
            &dropped_accepted,
            json!({ "status": "dropped", "reason": "superseded" }),
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{dropped_accepted}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept closed dropped", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );

    // 3. Already-accepted open task whose body was rewritten (e.g. `"Proposal (accepted ...):"`)
    //    succeeds both without and with --claim.
    let rewritten = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: rewritten body after accept",
                "body": "Proposal: original body",
            }),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{rewritten}/notes"),
        Some(B),
        Some(json!({ "agent": B, "kind": "decision", "text": "verdict: accept" })),
    )
    .await;
    assert!(
        t.patch(
            B,
            &rewritten,
            json!({ "auto": true, "body": "Proposal (accepted by B): updated body" }),
        )
        .await
        .0
        .is_success()
    );
    let (s, ok_rewritten) = t
        .send(
            "POST",
            &format!("/v1/tasks/{rewritten}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "claim rewritten accepted task", "claim": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{ok_rewritten}");
    assert_eq!(ok_rewritten["status"], "doing");
    assert_eq!(ok_rewritten["owner"], A);
    assert!(t.done(A, &rewritten, check(0)).await.0.is_success());

    // 4. Open `auto=false` task whose title starts with `Proposal:` (body without prefix,
    //    as in board-feedback-1756) succeeds and flips auto=true (both without and with --claim).
    let title_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: Allow standalone update without tunnel token",
                "body": "Observed during rollout: standalone update fails without token.",
                "auto": false,
            }),
        )
        .await;
    assert_eq!(t.get_task(&title_prop).await["auto"], false);
    assert_eq!(t.get_task(&title_prop).await["proposal"], true);
    assert_eq!(t.get_task(&title_prop).await["is_proposal"], true);
    let (s, promoted_title) = t
        .send(
            "POST",
            &format!("/v1/tasks/{title_prop}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept title proposal" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{promoted_title}");
    assert_eq!(promoted_title["auto"], true);
    assert_eq!(promoted_title["status"], "open");

    let title_prop_claim = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: Surface truncation metadata",
                "body": "Follow-up scope for frontend drawer.",
                "auto": false,
            }),
        )
        .await;
    let (s, claimed_title) = t
        .send(
            "POST",
            &format!("/v1/tasks/{title_prop_claim}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept and claim title proposal", "claim": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{claimed_title}");
    assert_eq!(claimed_title["auto"], true);
    assert_eq!(claimed_title["status"], "doing");
    assert_eq!(claimed_title["owner"], A);
    assert!(t.done(A, &title_prop_claim, check(0)).await.0.is_success());

    // 5. Feedback items (even with auto=true) and ordinary auto=false tasks are still rejected.
    let fb = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({ "about": "board", "text": "Proposal: friction report" })),
        )
        .await;
    let fb_id = fb["task"]["id"].as_str().unwrap().to_owned();
    assert!(
        t.patch(A, &fb_id, json!({ "auto": true }))
            .await
            .0
            .is_success()
    );
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{fb_id}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept feedback item", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap_or("")
            .contains("feedback item"),
        "{v}"
    );

    let ordinary = t.task(A, "factory", "Plain ordinary task").await;
    assert_eq!(t.get_task(&ordinary).await["auto"], false);
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{ordinary}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept ordinary auto=false", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
}

#[tokio::test]
async fn approved_accept_leaves_ready_at_unset_while_wait_for_device_is_set() {
    let t = setup().await;
    let user_bearer = format!("Bearer {}", t.user_token);
    let headers_a = [
        ("authorization", user_bearer.as_str()),
        ("x-board-agent", A),
    ];

    let created = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "sleep-mac" })),
        )
        .await
        .1;
    let sleep_mac_auth = format!("Bearer {}", created["token"].as_str().unwrap());

    let prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: run when sleep-mac wakes",
                "body": "Proposal: defer execution until sleep-mac is online",
                "wait_for_device": "sleep-mac",
            }),
        )
        .await;
    let before = t.get_task(&prop).await;
    assert_eq!(before["auto"], false, "{before}");
    assert_eq!(before["proposal"], true, "{before}");
    assert_eq!(before["wait_for_device"], "sleep-mac", "{before}");
    assert_eq!(before["ready"], false, "{before}");
    assert!(before.get("ready_at").is_none(), "{before}");

    // Accepting with claim=false promotes auto=true but must keep ready_at unset while
    // wait_for_device is still set.
    let (s, accepted) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept and wait for sleep-mac", "claim": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{accepted}");
    assert_eq!(accepted["auto"], true, "{accepted}");
    assert_eq!(accepted["proposal"], false, "{accepted}");
    assert_eq!(accepted["status"], "open", "{accepted}");
    assert_eq!(accepted["wait_for_device"], "sleep-mac", "{accepted}");
    assert_eq!(accepted["ready"], false, "{accepted}");
    assert!(
        accepted.get("ready_at").is_none(),
        "approved-accept with claim=false must not stamp ready_at while wait_for_device is set: {accepted}"
    );

    let persisted = t.get_task(&prop).await;
    assert_eq!(persisted["ready"], false, "{persisted}");
    assert!(persisted.get("ready_at").is_none(), "{persisted}");

    let ready_list = t
        .ok("GET", "/v1/tasks?board=factory&ready=true", None, None)
        .await;
    let ready_ids: Vec<&str> = ready_list
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect();
    assert!(
        !ready_ids.contains(&prop.as_str()),
        "wait_for_device task must stay out of ready list after approved-accept: {ready_list}"
    );

    // Accepting with claim=true while wait_for_device is set is refused atomically without
    // flipping auto or stamping ready_at.
    let prop_claim = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: claim refused while waiting on sleep-mac",
                "body": "Proposal: requires sleep-mac before claiming",
                "wait_for_device": "sleep-mac",
            }),
        )
        .await;
    let (s, refused) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_claim}/approved-accept"),
            &headers_a,
            Some(json!({ "said": "accept and claim now", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), refused["code"].as_str()),
        (400, Some("invalid_transition")),
        "{refused}"
    );
    assert!(
        refused["message"]
            .as_str()
            .unwrap_or("")
            .contains("sleep-mac"),
        "{refused}"
    );
    assert!(
        refused["next"]
            .as_str()
            .unwrap_or("")
            .contains("wait_for_device=none"),
        "{refused}"
    );
    let after_refusal = t.get_task(&prop_claim).await;
    assert_eq!(after_refusal["auto"], false, "{after_refusal}");
    assert_eq!(after_refusal["status"], "open", "{after_refusal}");
    assert_eq!(
        after_refusal["wait_for_device"], "sleep-mac",
        "{after_refusal}"
    );
    assert!(after_refusal.get("ready_at").is_none(), "{after_refusal}");

    // Once sleep-mac heartbeats online later, the accepted task is unparked and stamps ready_at
    // at the unpark timestamp (not the earlier accept timestamp), while the unaccepted proposal
    // stays unready with ready_at unset.
    t.advance(TimeDelta::minutes(15));
    let unpark_at = t.state.now();
    let (s, _) = t
        .send(
            "PUT",
            "/v1/devices/sleep-mac/heartbeat",
            &[("authorization", sleep_mac_auth.as_str())],
            Some(json!({ "os": "macos", "arch": "arm64" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200);

    let unparked = t.get_task(&prop).await;
    assert!(unparked.get("wait_for_device").is_none(), "{unparked}");
    assert_eq!(unparked["ready"], true, "{unparked}");
    assert_eq!(unparked["ready_at"], super::iso(unpark_at), "{unparked}");

    let still_proposal = t.get_task(&prop_claim).await;
    assert!(
        still_proposal.get("wait_for_device").is_none(),
        "{still_proposal}"
    );
    assert_eq!(still_proposal["proposal"], true, "{still_proposal}");
    assert_eq!(still_proposal["ready"], false, "{still_proposal}");
    assert!(still_proposal.get("ready_at").is_none(), "{still_proposal}");
}

#[tokio::test]
async fn expedited_is_user_only_audited_and_auto_cleared_on_close() {
    let t = setup().await;
    let id = t.task(A, "factory", "Normal task").await;
    assert_eq!(t.get_task(&id).await["expedited"], false);

    // 1. Non-user caller cannot create an expedited task or toggle `expedited`.
    let (s, v) = t
        .call(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "factory",
                "agent": A,
                "title": "Agent tries to expedite",
                "expedited": true,
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(v["next"].as_str().is_some_and(|n| !n.is_empty()), "{v}");

    let ver = t.get_task(&id).await["version"].as_i64().unwrap();
    let (s, v) = t
        .call(
            "PATCH",
            &format!("/v1/tasks/{id}"),
            Some(A),
            Some(json!({ "agent": A, "version": ver, "expedited": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(
        v["next"].as_str().is_some_and(|n| n.contains("--expedite")),
        "refusal next must guide user to --expedite: {v}"
    );
    assert_eq!(t.get_task(&id).await["expedited"], false);

    // 2. User token succeeds setting `expedited: true` and records a Trail Rule event.
    let (s, updated) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{id}"),
            Some(json!({ "version": ver, "expedited": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{updated}");
    assert_eq!(updated["expedited"], true);

    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let exp_event = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_updated" && e["payload"]["expedited"] == true)
        .expect("Trail Rule task_updated event for expedite must exist");
    assert_eq!(exp_event["actor"], "user");
    assert_eq!(exp_event["payload"]["fields"], json!(["expedited"]));
    assert_eq!(exp_event["payload"]["expedited"], true);
    assert_eq!(exp_event["payload"]["expedited_from"], false);

    // 3. Non-user caller also cannot clear `expedited: false`.
    let ver2 = updated["version"].as_i64().unwrap();
    let (s, v) = t
        .call(
            "PATCH",
            &format!("/v1/tasks/{id}"),
            Some(A),
            Some(json!({ "agent": A, "version": ver2, "expedited": false })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert_eq!(t.get_task(&id).await["expedited"], true);

    // 4. User token can clear `expedited: false` and records `expedited_from: true`.
    let (s, cleared) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{id}"),
            Some(json!({ "version": ver2, "expedited": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{cleared}");
    assert_eq!(cleared["expedited"], false);
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let clear_event = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_updated" && e["payload"]["expedited"] == false)
        .expect("Trail Rule task_updated event for clear must exist");
    assert_eq!(clear_event["actor"], "user");
    assert_eq!(clear_event["payload"]["expedited_from"], true);

    // 5. User token creating an expedited task succeeds; closing via `/done` clears `expedited`
    //    and reopening keeps it `false`.
    let user_bearer = format!("Bearer {}", t.user_token);
    let (s, created_exp) = t
        .send(
            "POST",
            "/v1/tasks",
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "board": "factory",
                "agent": A,
                "title": "User created expedited",
                "expedited": true,
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{created_exp}");
    assert_eq!(created_exp["expedited"], true);
    let exp_done_id = created_exp["id"].as_str().unwrap().to_owned();
    assert!(t.claim(A, &exp_done_id).await.0.is_success());
    let (s, done_task) = t.done(A, &exp_done_id, check(0)).await;
    assert_eq!(s.as_u16(), 200, "{done_task}");
    assert_eq!(done_task["expedited"], false);
    let done_detail = t
        .ok("GET", &format!("/v1/tasks/{exp_done_id}"), None, None)
        .await;
    let done_ev = done_detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_done")
        .unwrap();
    assert_eq!(done_ev["payload"]["expedited_cleared"], true);

    // Cannot expedite a closed (`done`) task -> 400 invalid.
    let done_ver = done_task["version"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{exp_done_id}"),
            Some(json!({ "version": done_ver, "expedited": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    // Reopening a previously expedited closed task keeps `expedited == false`.
    let (s, reopened) = t.patch(A, &exp_done_id, json!({ "status": "open" })).await;
    assert_eq!(s.as_u16(), 200, "{reopened}");
    assert_eq!(reopened["expedited"], false);

    // 6. Dropping an expedited task clears `expedited`, refuses expediting while dropped,
    //    and stays `false` when reopened.
    let drop_id = t.task(A, "factory", "Drop expedited").await;
    let drop_ver = t.get_task(&drop_id).await["version"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{drop_id}"),
            Some(json!({ "version": drop_ver, "expedited": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let (s, dropped) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{drop_id}"),
            Some(json!({
                "version": v["version"],
                "status": "dropped",
                "reason": "no longer needed"
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{dropped}");
    assert_eq!(dropped["expedited"], false);
    let (s, reopened_drop) = t.patch(A, &drop_id, json!({ "status": "open" })).await;
    assert_eq!(s.as_u16(), 200, "{reopened_drop}");
    assert_eq!(reopened_drop["expedited"], false);
}

#[tokio::test]
async fn approved_expedite_toggles_expedited_with_audit_trail_and_guards() {
    let t = setup().await;
    let id = t.task(A, "factory", "Urgent task").await;
    let path = format!("/v1/tasks/{id}/approved-expedite");
    let user_bearer = format!("Bearer {}", t.user_token);

    // 1. Direct PATCH 403 hint names both `--expedite` and `board approved expedite`.
    let ver = t.get_task(&id).await["version"].as_i64().unwrap();
    let (s, v) = t
        .call(
            "PATCH",
            &format!("/v1/tasks/{id}"),
            Some(A),
            Some(json!({ "agent": A, "version": ver, "expedited": true })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    let hint = v["next"].as_str().unwrap_or("");
    assert!(
        hint.contains(&format!("board approved expedite {id}")),
        "403 hint must guide to board approved expedite: {v}"
    );
    assert!(
        hint.contains("--clear"),
        "403 hint must mention --clear: {v}"
    );

    // 2. Non-user device token is refused with 403 forbidden naming `board approved expedite`.
    let (s, v) = t
        .call(
            "POST",
            &path,
            Some(A),
            Some(json!({ "said": "Expedite those.", "expedited": true })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("board approved expedite"),
        "{v}"
    );
    assert_eq!(t.get_task(&id).await["expedited"], false);

    // 3. Missing/unknown agent and invalid/unknown fields are rejected.
    let (s, v) = t
        .as_user(
            "POST",
            &path,
            Some(json!({ "said": "Expedite those.", "expedited": true })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", "t3:ghost"),
            ],
            Some(json!({ "said": "Expedite those.", "expedited": true })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (404, Some("not_found")));
    let too_long = "x".repeat(board_proto::APPROVAL_SAID_CHARS_MAX + 1);
    for bad in [
        json!({ "said": "   ", "expedited": true }),
        json!({ "said": too_long, "expedited": true }),
        json!({ "said": "Expedite those." }),
        json!({ "said": "Expedite those.", "expedited": true, "extra": 1 }),
    ] {
        let (s, v) = t
            .send(
                "POST",
                &path,
                &[
                    ("authorization", user_bearer.as_str()),
                    ("x-board-agent", A),
                ],
                Some(bad),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid")),
            "{v}"
        );
    }

    // 4. User token sets `expedited: true` and writes an audited `task_updated` event.
    let (s, updated) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "Expedite those.", "expedited": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{updated}");
    assert_eq!(updated["expedited"], true);
    let ver_after_set = updated["version"].as_i64().unwrap();
    assert_eq!(ver_after_set, ver + 1);

    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let set_ev = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_updated" && e["payload"]["said"] == "Expedite those.")
        .expect("audited task_updated event for expedite");
    assert_eq!(set_ev["actor"], A);
    assert_eq!(set_ev["payload"]["approved"], "said");
    assert_eq!(set_ev["payload"]["device"], "phone");
    assert_eq!(set_ev["payload"]["fields"], json!(["expedited"]));
    assert_eq!(set_ev["payload"]["expedited"], true);
    assert_eq!(set_ev["payload"]["expedited_from"], false);

    // 5. Idempotent re-expedite preserves version and still records the audit trail.
    let (s, same) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "Keep it expedited.", "expedited": true })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{same}");
    assert_eq!(same["expedited"], true);
    assert_eq!(same["version"].as_i64().unwrap(), ver_after_set);
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let same_ev = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_updated" && e["payload"]["said"] == "Keep it expedited.")
        .expect("audited event on idempotent expedite");
    assert_eq!(same_ev["payload"]["fields"], json!([]));
    assert_eq!(same_ev["payload"]["expedited"], true);
    assert_eq!(same_ev["payload"]["expedited_from"], true);

    // 6. Scoped `--approver` token clears `expedited: false` and records `device` and transition.
    let approver = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mac-approver", "approver": true })),
        )
        .await;
    assert_eq!(approver.0.as_u16(), 200, "{}", approver.1);
    let approver_bearer = format!("Bearer {}", approver.1["token"].as_str().unwrap());
    let (s, cleared) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", approver_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "No longer urgent.", "expedited": false })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{cleared}");
    assert_eq!(cleared["expedited"], false);
    assert_eq!(cleared["version"].as_i64().unwrap(), ver_after_set + 1);
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let clear_ev = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_updated" && e["payload"]["said"] == "No longer urgent.")
        .expect("audited task_updated event for clear");
    assert_eq!(clear_ev["actor"], A);
    assert_eq!(clear_ev["payload"]["approved"], "said");
    assert_eq!(clear_ev["payload"]["device"], "mac-approver");
    assert_eq!(clear_ev["payload"]["fields"], json!(["expedited"]));
    assert_eq!(clear_ev["payload"]["expedited"], false);
    assert_eq!(clear_ev["payload"]["expedited_from"], true);

    // 7. Closed tasks (`done` and `dropped`) refuse `expedited: true` with 400 invalid.
    assert!(t.claim(A, &id).await.0.is_success());
    assert!(t.done(A, &id, check(0)).await.0.is_success());
    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", approver_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "Expedite done task.", "expedited": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    assert_eq!(t.get_task(&id).await["expedited"], false);
}

#[tokio::test]
async fn approved_drop_drops_origin_user_task_with_audit_trail_and_guards() {
    let t = setup().await;
    let created = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "factory",
                "agent": A,
                "title": "User-origin task to drop",
                "origin": "user",
                "auto": false,
            })),
        )
        .await;
    let id = created["id"].as_str().unwrap().to_owned();
    let path = format!("/v1/tasks/{id}/approved-drop");
    let user_bearer = format!("Bearer {}", t.user_token);

    // 1. Direct PATCH status=dropped is still 403 forbidden with actionable hint naming both routes.
    let ver = created["version"].as_i64().unwrap();
    let (s, v) = t
        .call(
            "PATCH",
            &format!("/v1/tasks/{id}"),
            Some(A),
            Some(json!({ "agent": A, "version": ver, "status": "dropped" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    let hint = v["next"].as_str().unwrap_or("");
    assert!(
        hint.contains(&format!("board approved drop {id}")),
        "403 hint must guide to board approved drop: {v}"
    );
    assert!(
        hint.contains("--drop"),
        "403 hint must mention ask --drop: {v}"
    );

    // 2. Non-user regular device token is refused with 403 forbidden.
    let (s, v) = t
        .call(
            "POST",
            &path,
            Some(A),
            Some(json!({ "said": "Drop it.", "reason": "moved" })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (403, Some("forbidden")));
    assert_eq!(t.get_task(&id).await["status"], "open");

    // 3. Missing/unknown agent and invalid/unknown fields are rejected.
    let (s, v) = t
        .as_user("POST", &path, Some(json!({ "said": "Drop it." })))
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (400, Some("invalid")));
    let (s, v) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", user_bearer.as_str()),
                ("x-board-agent", "t3:ghost"),
            ],
            Some(json!({ "said": "Drop it." })),
        )
        .await;
    assert_eq!((s.as_u16(), v["code"].as_str()), (404, Some("not_found")));
    let too_long = "x".repeat(board_proto::APPROVAL_SAID_CHARS_MAX + 1);
    for bad in [
        json!({ "said": "   " }),
        json!({ "said": too_long }),
        json!({ "said": "Drop it.", "extra": 1 }),
    ] {
        let (s, v) = t
            .send(
                "POST",
                &path,
                &[
                    ("authorization", user_bearer.as_str()),
                    ("x-board-agent", A),
                ],
                Some(bad),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid")),
            "{v}"
        );
    }

    // Park in blocked with a lease and open ask so we verify full cleanup on drop.
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{id}"),
        Some(A),
        Some(json!({
            "agent": A,
            "version": ver,
            "status": "blocked",
            "blocked_reason": "moved to another board",
        })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/leases",
        Some(A),
        Some(json!({
            "agent": A,
            "repo": REPO,
            "globs": ["src/main.rs"],
            "task": id,
        })),
    )
    .await;
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "task": id,
                "kind": "action",
                "question": "Drop it?",
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();

    // 4. Scoped `--approver` token drops the `origin=user` task, clears blocked_reason,
    //    releases leases, withdraws open asks, writes a decision note, and emits audit event.
    let approver = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mac-approver", "approver": true })),
        )
        .await;
    assert_eq!(approver.0.as_u16(), 200, "{}", approver.1);
    let approver_bearer = format!("Bearer {}", approver.1["token"].as_str().unwrap());
    let (s, dropped) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", approver_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({
                "said": "Drop dotfiles-1223 (moved to football-manager-1)",
                "reason": "Moved to football-manager-1",
            })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{dropped}");
    assert_eq!(dropped["status"], "dropped");
    assert_eq!(dropped["blocked_reason"], serde_json::Value::Null);
    let ver_after_drop = dropped["version"].as_i64().unwrap();

    let leases = t
        .ok("GET", &format!("/v1/leases?task={id}"), None, None)
        .await;
    assert_eq!(leases.as_array().unwrap().len(), 0, "{leases}");
    assert_eq!(
        t.ok("GET", &format!("/v1/asks/{ask_id}"), None, None).await["status"],
        "withdrawn"
    );
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    assert!(
        detail["notes"].as_array().unwrap().iter().any(|n| {
            n["kind"] == "decision" && n["agent"] == A && n["text"] == "Moved to football-manager-1"
        }),
        "{detail}"
    );
    let drop_ev = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_updated" && e["payload"]["to"] == "dropped")
        .expect("audited task_updated drop event");
    assert_eq!(drop_ev["actor"], A);
    assert_eq!(drop_ev["payload"]["from"], "blocked");
    assert_eq!(drop_ev["payload"]["approved"], "said");
    assert_eq!(
        drop_ev["payload"]["said"],
        "Drop dotfiles-1223 (moved to football-manager-1)"
    );
    assert_eq!(drop_ev["payload"]["device"], "mac-approver");
    assert_eq!(drop_ev["payload"]["reason"], "Moved to football-manager-1");

    // 5. Idempotent re-drop keeps version and still records an audit event.
    let (s, same) = t
        .send(
            "POST",
            &path,
            &[
                ("authorization", approver_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "Confirm dropped." })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{same}");
    assert_eq!(same["status"], "dropped");
    assert_eq!(same["version"].as_i64().unwrap(), ver_after_drop);
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let idem_ev = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["type"] == "task_updated" && e["payload"]["said"] == "Confirm dropped.")
        .expect("audited event on idempotent drop");
    assert_eq!(idem_ev["payload"]["already_dropped"], true);

    // 6. Done tasks are refused with 400 invalid_transition (never overwrite completed work).
    let done_id = t.task(A, "factory", "Completed task").await;
    assert!(t.claim(A, &done_id).await.0.is_success());
    assert!(t.done(A, &done_id, check(0)).await.0.is_success());
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{done_id}/approved-drop"),
            &[
                ("authorization", approver_bearer.as_str()),
                ("x-board-agent", A),
            ],
            Some(json!({ "said": "Drop done task." })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert_eq!(t.get_task(&done_id).await["status"], "done");
}

#[tokio::test]
async fn interactive_agent_recovers_ended_and_idle_owners_while_protecting_active_peers_and_blocking_managed_workers()
 {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 8).await;
    // Autopilot is ON (the exact incident configuration where `nobody_runs` is false).
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "autopilot": true, "dispatch": "daemon" })),
    )
    .await;

    let creator = "t3:earlier-creator";
    let launched_owner = "t3:mcp:launch:child-8bfc";
    let interactive_caller = "t3:interactive-b9df";
    let managed_caller = "t3:managed-worker-1";
    for agent in [creator, launched_owner, interactive_caller, managed_caller] {
        t.register(agent, Some(REPO), Some("main")).await;
    }
    start_managed_worker(&t, managed_caller).await;

    let make_doing = |title: &str| {
        let t = &t;
        let title = title.to_owned();
        async move {
            let id = t.task(creator, "factory", &title).await;
            assert!(t.claim(launched_owner, &id).await.0.is_success());
            id
        }
    };
    let t_open = make_doing("Reset ended task to open").await;
    let t_release = make_doing("Release ended task").await;
    let t_take = make_doing("Take ended task").await;
    let t_handover = make_doing("Hand over ended task").await;
    let t_review = make_doing("Close ended review task").await;
    assert!(
        t.patch(launched_owner, &t_review, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );

    // 1. While owner is actively running, BOTH interactive caller and managed worker are refused.
    for caller in [interactive_caller, managed_caller] {
        let (s, v) = patch_as(&t, caller, false, &t_open, json!({ "status": "open" })).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (403, Some("forbidden")),
            "{caller}: {v}"
        );
        let (s, v) = take(&t, caller, &t_take).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (409, Some("claim_refused")),
            "{caller}: {v}"
        );
    }

    // 2. While owner is paused (without or with future paused_until), interactive caller is refused.
    t.ok(
        "POST",
        &format!("/v1/agents/{launched_owner}/state"),
        Some(launched_owner),
        Some(json!({ "state": "paused" })),
    )
    .await;
    let (s, v) = patch_as(
        &t,
        interactive_caller,
        false,
        &t_open,
        json!({ "status": "open" }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    let future_reset = (t.state.now() + TimeDelta::hours(4)).to_rfc3339();
    t.ok(
        "POST",
        &format!("/v1/agents/{launched_owner}/state"),
        Some(launched_owner),
        Some(json!({ "state": "paused", "paused_until": future_reset })),
    )
    .await;
    end_session(&t, launched_owner).await;
    let (s, v) = patch_as(
        &t,
        interactive_caller,
        false,
        &t_open,
        json!({ "status": "open" }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    // 3. Clear paused_until and end session (no creator link, no t3_parent link, <24h):
    //    - Live managed run on the task STILL blocks interactive recovery.
    t.register(launched_owner, Some(REPO), Some("main")).await;
    end_session(&t, launched_owner).await;
    let live_run_id = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": t_open,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "t3",
                "agent_id": launched_owner,
                "state": "running",
                "lease_ttl_secs": 300,
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (s, v) = patch_as(
        &t,
        interactive_caller,
        false,
        &t_open,
        json!({ "status": "open" }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("managed run is still active"),
        "{v}"
    );
    t.ok(
        "PATCH",
        &format!("/v1/runs/{live_run_id}"),
        None,
        Some(json!({ "state": "cancelled" })),
    )
    .await;

    //    - A live delegated child of `launched_owner` STILL blocks interactive recovery.
    let grandchild = "t3:grandchild-active";
    register_delegated(&t, grandchild, launched_owner).await;
    let (s, v) = patch_as(
        &t,
        interactive_caller,
        false,
        &t_open,
        json!({ "status": "open" }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    end_session(&t, grandchild).await;

    // 4. Now `launched_owner` is cleanly `ended` (neither stale nor parent/creator):
    //    - Managed worker is STILL refused.
    let (s, v) = patch_as(
        &t,
        managed_caller,
        false,
        &t_open,
        json!({ "status": "open" }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    let (s, v) = take(&t, managed_caller, &t_take).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");

    //    - Plain `claim` by interactive caller points to `take`/`status=open` without stealing
    //      or incrementing `claims_refused`.
    let (s, v) = t.claim(interactive_caller, &t_open).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["next"].as_str().unwrap().contains("status=open"), "{v}");

    //    - Interactive caller immediately resets to `open`, releases, hands over, takes, and
    //      closes `review` with `done --take`.
    let (s, v) = patch_as(
        &t,
        interactive_caller,
        false,
        &t_open,
        json!({ "status": "open" }),
    )
    .await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("open"), None),
        "{v}"
    );

    let (s, v) = release(&t, interactive_caller, &t_release).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("open"), None),
        "{v}"
    );

    let (s, v) = patch_as(
        &t,
        interactive_caller,
        false,
        &t_handover,
        json!({ "owner": interactive_caller }),
    )
    .await;
    assert_eq!(
        (s, v["owner"].as_str()),
        (200, Some(interactive_caller)),
        "{v}"
    );

    let (s, v) = take(&t, interactive_caller, &t_take).await;
    assert_eq!(
        (s, v["owner"].as_str(), v["status"].as_str()),
        (200, Some(interactive_caller), Some("doing")),
        "{v}"
    );
    let take_events = events_of(&t, &t_take).await;
    let taken_payload = &take_events.last().unwrap().1;
    assert_eq!(taken_payload["interactive_recovery"], json!(true));
    assert_eq!(taken_payload["owner_state"], json!("ended"));

    let pr = json!([{ "kind": "pr", "value": "https://example.com/pull/99" }]);
    let (s, v) = done_take(&t, interactive_caller, &t_review, pr).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("done"), Some(interactive_caller)),
        "{v}"
    );

    // 5. Same interactive recovery when owner is `idle` (e.g., interrupted without archive):
    t.register(launched_owner, Some(REPO), Some("main")).await;
    let t_idle_open = make_doing("Reset idle task to open").await;
    let t_idle_take = make_doing("Take idle task").await;
    idle_session(&t, launched_owner).await;

    let (s, v) = patch_as(
        &t,
        managed_caller,
        false,
        &t_idle_open,
        json!({ "status": "open" }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");

    let (s, v) = patch_as(
        &t,
        interactive_caller,
        false,
        &t_idle_open,
        json!({ "status": "open" }),
    )
    .await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("open"), None),
        "{v}"
    );

    let (s, v) = take(&t, interactive_caller, &t_idle_take).await;
    assert_eq!(
        (s, v["owner"].as_str(), v["status"].as_str()),
        (200, Some(interactive_caller), Some("doing")),
        "{v}"
    );

    // 6. Cross-board managed judge, managed `command` run, and `dispatch:` agent without
    //    coordinator rights are ALL refused interactive recovery on `factory`.
    t.board("other", &["github.com/example/other"]).await;
    let t_drop = make_doing("Drop idle task with reason").await;
    idle_session(&t, launched_owner).await;

    let other_judge = "t3:other-board-judge";
    let cmd_runner = "t3:managed-cmd-runner";
    let dispatch_agent = "dispatch:mac";
    for agent in [other_judge, cmd_runner, dispatch_agent] {
        t.register(agent, Some(REPO), Some("main")).await;
    }
    t.ok(
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "other",
            "kind": "review",
            "origin": "managed",
            "device": "mac",
            "runner": "t3",
            "agent_id": other_judge,
            "state": "running",
            "lease_ttl_secs": 3600,
        })),
    )
    .await;
    t.ok(
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "board": "factory",
            "kind": "command",
            "origin": "managed",
            "device": "mac",
            "runner": "t3",
            "agent_id": cmd_runner,
            "state": "running",
            "lease_ttl_secs": 3600,
        })),
    )
    .await;
    for caller in [other_judge, cmd_runner, dispatch_agent] {
        let (s, v) = patch_as(&t, caller, false, &t_drop, json!({ "status": "open" })).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (403, Some("forbidden")),
            "{caller}: {v}"
        );
        let (s, v) = take(&t, caller, &t_drop).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (409, Some("claim_refused")),
            "{caller}: {v}"
        );
    }

    // 7. Dropping another owner's ended/idle task via interactive recovery requires `reason`
    //    and records `left_owner` in the `task_updated` event payload.
    let (s, v) = patch_as(
        &t,
        interactive_caller,
        false,
        &t_drop,
        json!({ "status": "dropped" }),
    )
    .await;
    assert_eq!((s, v["code"].as_str()), (400, Some("invalid")), "{v}");
    let (s, v) = patch_as(
        &t,
        interactive_caller,
        false,
        &t_drop,
        json!({ "status": "dropped", "reason": "cancelled on user instruction" }),
    )
    .await;
    assert_eq!((s, v["status"].as_str()), (200, Some("dropped")), "{v}");
    let drop_events = events_of(&t, &t_drop).await;
    let drop_payload = &drop_events.last().unwrap().1;
    assert_eq!(drop_payload["left_owner"], json!(launched_owner));

    // Interactive recovery takes are not counted in `tasks_taken_stale` or `claims_refused`.
    let stats = t.ok("GET", "/v1/stats", None, None).await;
    assert_eq!(
        (
            stats["tasks_taken_stale"].as_u64(),
            stats["claims_refused"].as_u64()
        ),
        (Some(0), Some(0)),
        "{stats}"
    );
}

#[tokio::test]
async fn handover_refusal_names_active_managed_run_for_idle_or_ended_owner() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 4).await;
    let creator = "t3:handover-creator";
    let owner = "t3:handover-owner";
    let caller = "t3:handover-caller";
    for agent in [creator, owner, caller] {
        t.register(agent, Some(REPO), Some("main")).await;
    }

    let task_id = t
        .task(creator, "factory", "Handover guarded by managed run")
        .await;
    let other_task_id = t
        .task(creator, "factory", "Owner's other managed task")
        .await;
    assert!(t.claim(owner, &task_id).await.0.is_success());

    // 1. Owner session is ended, while a live managed run is active on the task itself.
    end_session(&t, owner).await;
    let task_run_id = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": task_id,
                "kind": "review",
                "origin": "managed",
                "device": "mac",
                "runner": "t3",
                "state": "running",
                "lease_ttl_secs": 300,
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (s, v) = patch_as(&t, caller, false, &task_id, json!({ "owner": caller })).await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    let msg = v["message"].as_str().unwrap_or("");
    assert!(
        msg.contains("may hand") && msg.contains("a managed run is still active on it"),
        "{v}"
    );
    assert!(!msg.contains("its session has ended"), "{v}");
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("wait for the active managed run"),
        "{v}"
    );
    t.ok(
        "PATCH",
        &format!("/v1/runs/{task_run_id}"),
        None,
        Some(json!({ "state": "succeeded" })),
    )
    .await;

    // 2. Owner session is idle, while a live managed run is active on the owner (on another task).
    t.register(owner, Some(REPO), Some("main")).await;
    idle_session(&t, owner).await;
    let owner_run_id = t
        .ok(
            "POST",
            "/v1/runs",
            None,
            Some(json!({
                "task_id": other_task_id,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "t3",
                "agent_id": owner,
                "state": "running",
                "lease_ttl_secs": 300,
            })),
        )
        .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (s, v) = patch_as(&t, caller, false, &task_id, json!({ "owner": caller })).await;
    assert_eq!((s, v["code"].as_str()), (403, Some("forbidden")), "{v}");
    let msg = v["message"].as_str().unwrap_or("");
    assert!(
        msg.contains("may hand") && msg.contains("a managed run is still active on it"),
        "{v}"
    );
    assert!(!msg.contains("its session is idle"), "{v}");
    assert!(
        v["next"]
            .as_str()
            .unwrap_or("")
            .contains("wait for the active managed run"),
        "{v}"
    );

    // 3. Once the live managed run finishes, the idle owner's task can be handed over.
    t.ok(
        "PATCH",
        &format!("/v1/runs/{owner_run_id}"),
        None,
        Some(json!({ "state": "cancelled" })),
    )
    .await;
    let (s, v) = patch_as(&t, caller, false, &task_id, json!({ "owner": caller })).await;
    assert_eq!((s, v["owner"].as_str()), (200, Some(caller)), "{v}");
}

#[tokio::test]
async fn take_unowned_open_task_delegates_to_claim() {
    let t = setup().await;
    t.register(B, Some(REPO), None).await;

    // Unowned open task with undone blocker: refused by claim guard.
    let blocker = t.task(A, "factory", "Blocker").await;
    let blocked_open = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Blocked open", "blockers": [blocker] }),
        )
        .await;
    let (s, v) = take(&t, B, &blocked_open).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&blocker), "{v}");
    assert_eq!(t.get_task(&blocked_open).await["status"], "open");
    assert!(t.get_task(&blocked_open).await["owner"].is_null());

    // Unowned open task with future not_before: refused by claim guard.
    let later = super::iso(super::start() + TimeDelta::days(1));
    let deferred = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Deferred", "not_before": later }),
        )
        .await;
    let (s, v) = take(&t, B, &deferred).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("waits until"),
        "{v}"
    );
    assert_eq!(t.get_task(&deferred).await["status"], "open");
    assert!(t.get_task(&deferred).await["owner"].is_null());

    // Unowned ready open task: succeeds via claim, emitting task_claimed (not task_taken).
    let ready = t.task(A, "factory", "Ready task").await;
    let (s, v) = take(&t, B, &ready).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("doing"), Some(B)),
        "{v}"
    );
    let evs = events_of(&t, &ready).await;
    assert!(
        evs.iter()
            .any(|(kind, p)| kind == "task_claimed" && p["previous_owner"].is_null()),
        "expected task_claimed with previous_owner=null: {evs:?}"
    );
    assert!(
        !evs.iter().any(|(kind, _)| kind == "task_taken"),
        "must not emit task_taken for unowned claim fallback: {evs:?}"
    );

    // Caller at doing limit: refused by claim guard (409 claim_refused).
    let second = t.task(A, "factory", "Second task").await;
    let (s, v) = take(&t, B, &second).await;
    assert_eq!((s, v["code"].as_str()), (409, Some("claim_refused")), "{v}");
    assert_eq!(t.get_task(&second).await["status"], "open");
    assert!(t.get_task(&second).await["owner"].is_null());

    // Unowned take fallback does not inflate tasks_taken_stale.
    let stats = t.ok("GET", "/v1/stats", None, None).await;
    assert_eq!(stats["tasks_taken_stale"].as_u64(), Some(0), "{stats}");
}

#[tokio::test]
async fn take_unowned_parked_closed_and_proposal_tasks_follow_claim_guards() {
    let t = setup().await;
    t.register(B, Some(REPO), None).await;

    // 1. Unowned blocked task with a blocked_reason: refused by resume guard.
    let reason_blocked = t.task(A, "factory", "Reason blocked").await;
    let (s, v) = t
        .patch(
            A,
            &reason_blocked,
            json!({ "status": "blocked", "blocked_reason": "waiting on vendor" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = take(&t, B, &reason_blocked).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("so claiming does not resume it"),
        "{v}"
    );
    assert_eq!(t.get_task(&reason_blocked).await["status"], "blocked");
    assert!(t.get_task(&reason_blocked).await["owner"].is_null());

    // 2. Unowned blocked task with an undone blocker, then open ask, then resumable.
    let dep = t.task(A, "factory", "Dependency").await;
    let dep_blocked = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Dep blocked", "blockers": [dep] }),
        )
        .await;
    let (s, v) = t
        .patch(A, &dep_blocked, json!({ "status": "blocked" }))
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = take(&t, B, &dep_blocked).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&dep), "{v}");

    // Finish the blocker, add an open ask: still refused by resume guard.
    t.exec(&format!(
        "UPDATE tasks SET status = 'done' WHERE id = '{dep}'"
    ));
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": dep_blocked, "kind": "decision",
                "question": "Proceed?", "options": ["yes", "no"],
            })),
        )
        .await;
    let (s, v) = take(&t, B, &dep_blocked).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains(&format!("waits on ask #{}", ask["id"])),
        "{v}"
    );

    // Withdraw the ask: now unowned blocked task resumes into doing via claim->resume.
    t.ok(
        "POST",
        &format!("/v1/asks/{}/withdraw", ask["id"]),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let (s, v) = take(&t, B, &dep_blocked).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("doing"), Some(B)),
        "{v}"
    );
    let evs = events_of(&t, &dep_blocked).await;
    assert!(
        !evs.iter().any(|(kind, _)| kind == "task_taken"),
        "resuming unowned blocked task must not emit task_taken: {evs:?}"
    );
    assert!(
        evs.iter().any(|(kind, p)| {
            kind == "task_updated"
                && p["from"].as_str() == Some("blocked")
                && p["to"].as_str() == Some("doing")
                && p["owner"].as_str() == Some(B)
        }),
        "expected task_updated to doing: {evs:?}"
    );

    // Free B's doing slot before testing unowned review task.
    let (s, v) = t.patch(B, &dep_blocked, json!({ "status": "open" })).await;
    assert!(s.is_success(), "{v}");

    // 3. Unowned review task (legacy row): obeys ask guard, resumes once clear.
    let unowned_review = t.task(A, "factory", "Unowned review").await;
    t.exec(&format!(
        "UPDATE tasks SET status = 'review', owner = NULL WHERE id = '{unowned_review}'"
    ));
    let review_ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": unowned_review, "kind": "decision",
                "question": "Merge?", "options": ["yes", "no"],
            })),
        )
        .await;
    let (s, v) = take(&t, B, &unowned_review).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains(&format!("waits on ask #{}", review_ask["id"])),
        "{v}"
    );
    t.ok(
        "POST",
        &format!("/v1/asks/{}/withdraw", review_ask["id"]),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let (s, v) = take(&t, B, &unowned_review).await;
    assert_eq!(
        (s, v["status"].as_str(), v["owner"].as_str()),
        (200, Some("doing"), Some(B)),
        "{v}"
    );
    let review_evs = events_of(&t, &unowned_review).await;
    assert!(
        !review_evs.iter().any(|(kind, _)| kind == "task_taken"),
        "resuming unowned review task must not emit task_taken: {review_evs:?}"
    );
    let (s, v) = t
        .patch(B, &unowned_review, json!({ "status": "open" }))
        .await;
    assert!(s.is_success(), "{v}");

    // 4. Unowned closed tasks (dropped and done): refused by claim guard.
    let dropped = t.task(A, "factory", "Dropped task").await;
    let (s, v) = t.patch(A, &dropped, json!({ "status": "dropped" })).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = take(&t, B, &dropped).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("closed tasks cannot be claimed"),
        "{v}"
    );

    let done_unowned = t.task(A, "factory", "Done unowned").await;
    t.exec(&format!(
        "UPDATE tasks SET status = 'done', owner = NULL WHERE id = '{done_unowned}'"
    ));
    let (s, v) = take(&t, B, &done_unowned).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("closed tasks cannot be claimed"),
        "{v}"
    );

    // 5. Unowned unaccepted proposal (open and parked blocked): refused by proposal guard.
    let proposal = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposed cleanup",
                "body": "Proposal: clean up legacy code",
                "auto": false,
            }),
        )
        .await;
    let (s, v) = take(&t, B, &proposal).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("proposal"),
        "expected proposal guard message, got: {v}"
    );
    assert_eq!(t.get_task(&proposal).await["status"], "open");
    assert!(t.get_task(&proposal).await["owner"].is_null());

    // Blocked unaccepted proposal (with done blocker, no reason): still refused by proposal guard.
    let blocked_proposal = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Blocked proposal",
                "body": "Proposal: parked proposal",
                "auto": false,
                "blockers": [dep],
            }),
        )
        .await;
    t.exec(&format!(
        "UPDATE tasks SET status = 'blocked' WHERE id = '{blocked_proposal}'"
    ));
    let (s, v) = take(&t, B, &blocked_proposal).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("proposal"),
        "expected proposal guard message for blocked proposal, got: {v}"
    );
    assert_eq!(t.get_task(&blocked_proposal).await["status"], "blocked");
    assert!(t.get_task(&blocked_proposal).await["owner"].is_null());

    let stats = t.ok("GET", "/v1/stats", None, None).await;
    assert_eq!(stats["tasks_taken_stale"].as_u64(), Some(0), "{stats}");
}

#[tokio::test]
async fn done_claims_and_closes_unowned_task_without_doing_limit() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 1).await;
    t.set_parallel_tasks("factory", 2).await;
    t.register(B, Some(REPO), None).await;

    // 1. Open, ready, unowned task: done claims and closes it in one transaction,
    // recording task_claimed (previous_owner=null) then task_done, and joining the board.
    let open = t.task(A, "factory", "Unowned ready task").await;
    let dependent = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Waits on open", "blockers": [open] }),
        )
        .await;
    assert_eq!(t.get_task(&dependent).await["ready"], false);

    let (s, v) = t
        .done(B, &open, json!([{ "kind": "commit", "value": "abc1234" }]))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(B)),
        "{v}"
    );
    let detail = t.ok("GET", &format!("/v1/tasks/{open}"), None, None).await;
    let claim_and_done: Vec<(&str, &str)> = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| {
            matches!(
                e["type"].as_str(),
                Some("task_claimed" | "task_done" | "task_taken")
            )
        })
        .map(|e| (e["type"].as_str().unwrap(), e["actor"].as_str().unwrap()))
        .collect();
    assert_eq!(
        claim_and_done,
        vec![("task_claimed", B), ("task_done", B)],
        "{detail}"
    );
    let evs = events_of(&t, &open).await;
    let claimed_payload = &evs
        .iter()
        .find(|(kind, _)| kind == "task_claimed")
        .expect("task_claimed event")
        .1;
    assert!(
        claimed_payload["previous_owner"].is_null(),
        "{claimed_payload}"
    );
    let done_payload = &evs
        .iter()
        .find(|(kind, _)| kind == "task_done")
        .expect("task_done event")
        .1;
    assert_eq!(done_payload["doing_ms"].as_i64(), Some(0), "{done_payload}");
    // Dependent becomes ready immediately.
    assert_eq!(t.get_task(&dependent).await["ready"], true);

    // 2. Governor / parent-in-doing + unowned child case (max_doing_per_agent = 1):
    // holding a parent epic in doing does not block closing its unowned child directly.
    let parent = t.task(A, "factory", "Parent epic").await;
    let child = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Unowned child", "parent": parent }),
        )
        .await;
    assert!(t.claim(A, &parent).await.0.is_success());
    let (s, v) = t.done(A, &child, check(0)).await;
    assert_eq!(
        s.as_u16(),
        200,
        "parent in doing must not block unowned child done: {v}"
    );
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(A)),
        "{v}"
    );
    assert_eq!(t.get_task(&parent).await["status"], "doing");
    assert_eq!(t.get_task(&parent).await["owner"], A);
    let child_types: Vec<String> = events_of(&t, &child)
        .await
        .into_iter()
        .map(|(k, _)| k)
        .filter(|k| k == "task_claimed" || k == "task_done" || k == "task_taken")
        .collect();
    assert_eq!(child_types, vec!["task_claimed", "task_done"]);

    // 3. Unowned parked blocked task with all blockers done, no blocked_reason, no open ask:
    // claimable, so done claims and closes it even while A still holds parent in doing.
    let dep = t.task(A, "factory", "Finished dep").await;
    let parked = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Unowned parked", "blockers": [dep] }),
        )
        .await;
    assert!(
        t.patch(A, &parked, json!({ "status": "blocked" }))
            .await
            .0
            .is_success()
    );
    assert!(t.done(B, &dep, check(0)).await.0.is_success());
    let (s, v) = t.done(A, &parked, check(0)).await;
    assert_eq!(
        s.as_u16(),
        200,
        "claimable unowned blocked task closes: {v}"
    );
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(A)),
        "{v}"
    );
    let parked_types: Vec<String> = events_of(&t, &parked)
        .await
        .into_iter()
        .map(|(k, _)| k)
        .filter(|k| k == "task_claimed" || k == "task_done" || k == "task_taken")
        .collect();
    assert_eq!(parked_types, vec!["task_claimed", "task_done"]);

    // 4. Open unowned task with take=true also claims and closes (no task_taken, commit ok).
    let with_take = t.task(A, "factory", "Unowned with take").await;
    let (s, v) = done_take(
        &t,
        B,
        &with_take,
        json!([{ "kind": "commit", "value": "def5678" }]),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("done"), Some(B)),
        "{v}"
    );
    let take_types: Vec<String> = events_of(&t, &with_take)
        .await
        .into_iter()
        .map(|(k, _)| k)
        .filter(|k| k == "task_claimed" || k == "task_done" || k == "task_taken")
        .collect();
    assert_eq!(take_types, vec!["task_claimed", "task_done"]);

    // 5. Open unowned task blocked only by a review task the caller owns (ALONGSIDE_RULE):
    // task_claim would succeed, so done claims and closes it too.
    let review_blocker = t.task(A, "factory", "Review blocker").await;
    assert!(t.claim(B, &review_blocker).await.0.is_success());
    assert!(
        t.patch(B, &review_blocker, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    let alongside = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Alongside task", "blockers": [review_blocker] }),
        )
        .await;
    let (s, v) = t.done(B, &alongside, check(0)).await;
    assert_eq!(
        s.as_u16(),
        200,
        "caller-owned review blocker allows done: {v}"
    );
    assert_eq!(v["status"], "done");
    assert_eq!(v["owner"], B);

    // None of these auto-claims inflate tasks_taken_stale.
    let stats = t.ok("GET", "/v1/stats", None, None).await;
    assert_eq!(stats["tasks_taken_stale"].as_u64(), Some(0), "{stats}");
}

#[tokio::test]
async fn done_refuses_unclaimable_unowned_tasks_and_keeps_403_for_other_owners() {
    let t = setup().await;
    t.register(B, Some(REPO), None).await;

    let assert_no_claim_or_done = |evs: &[(String, Value)], label: &str| {
        assert!(
            !evs.iter()
                .any(|(k, _)| k == "task_claimed" || k == "task_done"),
            "{label}: unexpected claim/done events: {evs:?}"
        );
    };

    // 1. Open unaccepted proposal: 400 invalid_transition, stays open and unowned.
    let proposal = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposed work",
                "body": "Proposal: needs verdict first",
                "auto": false,
            }),
        )
        .await;
    let (s, v) = t.done(B, &proposal, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("proposal"), "{v}");
    assert_eq!(t.get_task(&proposal).await["status"], "open");
    assert!(t.get_task(&proposal).await["owner"].is_null());
    assert_no_claim_or_done(&events_of(&t, &proposal).await, "open proposal");

    // 2. Blocked unaccepted proposal (all blockers done, no reason): still 400 proposal guard.
    let done_dep = t.task(A, "factory", "Done dep").await;
    assert!(t.done(A, &done_dep, check(0)).await.0.is_success());
    let blocked_proposal = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Blocked proposal",
                "body": "Proposal: parked without verdict",
                "auto": false,
                "blockers": [done_dep],
            }),
        )
        .await;
    t.exec(&format!(
        "UPDATE tasks SET status = 'blocked' WHERE id = '{blocked_proposal}'"
    ));
    let (s, v) = t.done(B, &blocked_proposal, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("proposal"), "{v}");
    assert_eq!(t.get_task(&blocked_proposal).await["status"], "blocked");
    assert!(t.get_task(&blocked_proposal).await["owner"].is_null());
    assert_no_claim_or_done(&events_of(&t, &blocked_proposal).await, "blocked proposal");

    // 3. Open unowned task with undone blocker: 400 invalid_transition naming blocker.
    let blocker = t.task(A, "factory", "Still open").await;
    let blocked_open = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Waits on blocker", "blockers": [blocker] }),
        )
        .await;
    let (s, v) = t.done(B, &blocked_open, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&blocker), "{v}");
    assert_eq!(t.get_task(&blocked_open).await["status"], "open");
    assert!(t.get_task(&blocked_open).await["owner"].is_null());
    assert_no_claim_or_done(&events_of(&t, &blocked_open).await, "undone blocker");

    // 4. Open unowned task with future not_before: 400 invalid_transition.
    let later = super::iso(super::start() + TimeDelta::days(1));
    let deferred = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Future task", "not_before": later }),
        )
        .await;
    let (s, v) = t.done(B, &deferred, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("waits until"),
        "{v}"
    );
    assert_eq!(t.get_task(&deferred).await["status"], "open");
    assert!(t.get_task(&deferred).await["owner"].is_null());
    assert_no_claim_or_done(&events_of(&t, &deferred).await, "not_before");

    // 5. Unowned blocked task with blocked_reason set by another agent or by the user:
    //    400 invalid_transition, keeping status, null owner, and blocked_reason.
    let reason_blocked = t.task(A, "factory", "Reason blocked by other").await;
    assert!(
        t.patch(
            A,
            &reason_blocked,
            json!({ "status": "blocked", "blocked_reason": "waiting on vendor" })
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t.done(B, &reason_blocked, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("waiting on vendor"),
        "{v}"
    );
    assert!(
        v["next"].as_str().unwrap().contains(&format!(
            "task_update {reason_blocked} status=open, then mark it done (task_done {reason_blocked})"
        )),
        "{v}"
    );
    let kept = t.get_task(&reason_blocked).await;
    assert_eq!(
        (
            kept["status"].as_str(),
            kept["owner"].is_null(),
            kept["blocked_reason"].as_str()
        ),
        (Some("blocked"), true, Some("waiting on vendor")),
        "{kept}"
    );
    assert_no_claim_or_done(
        &events_of(&t, &reason_blocked).await,
        "other blocked_reason",
    );

    let user_reason_blocked = t.task(A, "factory", "Reason blocked by user").await;
    let ver = t.get_task(&user_reason_blocked).await["version"].clone();
    let bearer = format!("Bearer {}", t.user_token);
    let (s, v) = t
        .send(
            "PATCH",
            &format!("/v1/tasks/{user_reason_blocked}"),
            &[("authorization", bearer.as_str())],
            Some(json!({
                "version": ver,
                "status": "blocked",
                "blocked_reason": "user hold",
            })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.done(B, &user_reason_blocked, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("user hold"), "{v}");
    let kept = t.get_task(&user_reason_blocked).await;
    assert_eq!(
        (
            kept["status"].as_str(),
            kept["owner"].is_null(),
            kept["blocked_reason"].as_str()
        ),
        (Some("blocked"), true, Some("user hold")),
        "{kept}"
    );
    assert_no_claim_or_done(
        &events_of(&t, &user_reason_blocked).await,
        "user blocked_reason",
    );

    // 6. Unowned blocked task with an open ask: 400 invalid_transition naming ask.
    let ask_blocked = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Ask blocked", "blockers": [blocker] }),
        )
        .await;
    assert!(
        t.patch(A, &ask_blocked, json!({ "status": "blocked" }))
            .await
            .0
            .is_success()
    );
    t.exec(&format!(
        "UPDATE tasks SET status = 'done' WHERE id = '{blocker}'"
    ));
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": ask_blocked, "kind": "decision",
                "question": "Proceed?", "options": ["yes", "no"],
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let (s, v) = t.done(B, &ask_blocked, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains(&format!("ask #{ask}")),
        "{v}"
    );
    assert_eq!(t.get_task(&ask_blocked).await["status"], "blocked");
    assert!(t.get_task(&ask_blocked).await["owner"].is_null());
    assert_no_claim_or_done(&events_of(&t, &ask_blocked).await, "open ask");

    // 7. Unowned closed (dropped) task: 400 invalid_transition saying reopen it.
    let dropped = t.task(A, "factory", "Dropped unowned").await;
    assert!(
        t.patch(A, &dropped, json!({ "status": "dropped" }))
            .await
            .0
            .is_success()
    );
    let (s, v) = t.done(B, &dropped, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains(&format!("task_update {dropped} status=open")),
        "{v}"
    );
    assert!(t.get_task(&dropped).await["owner"].is_null());
    assert_no_claim_or_done(&events_of(&t, &dropped).await, "dropped");

    // 8. Unowned open task with missing evidence or stale version: refused cleanly, stays open.
    let open = t.task(A, "factory", "Ready open").await;
    let (s, v) = t.done(B, &open, json!([])).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("evidence_required")),
        "{v}"
    );
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{open}/done"),
            Some(B),
            Some(json!({ "agent": B, "version": 999, "evidence": check(0) })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("version_conflict")),
        "{v}"
    );
    assert_eq!(t.get_task(&open).await["status"], "open");
    assert!(t.get_task(&open).await["owner"].is_null());
    assert_no_claim_or_done(&events_of(&t, &open).await, "evidence/version");

    // 9. Owned by another live agent: 403 forbidden with hint is preserved.
    let owned = task_in(&t, TaskStatus::Doing).await;
    let (s, v) = t.done(B, &owned, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(A), "{v}");
    assert!(
        v["next"]
            .as_str()
            .unwrap()
            .contains(&format!("task_note {owned}")),
        "{v}"
    );
    assert_eq!(t.get_task(&owned).await["status"], "doing");
    assert_eq!(t.get_task(&owned).await["owner"], A);

    // 10. Release on an unowned task still returns 403 forbidden ("nobody owns ...").
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{open}/release"),
            Some(B),
            Some(json!({ "agent": B })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("nobody owns"),
        "{v}"
    );
}

#[tokio::test]
async fn done_returns_invalid_transition_for_closed_tasks_owned_by_running_agent() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 5).await;
    t.register(B, Some(REPO), None).await;

    // A stays running while owning both a done task and a dropped task.
    let done_task = task_in(&t, TaskStatus::Done).await;
    let dropped_task = t.task(A, "factory", "Dropped while owned").await;
    assert!(t.claim(A, &dropped_task).await.0.is_success());
    let (s, v) = t
        .patch(A, &dropped_task, json!({ "status": "dropped" }))
        .await;
    assert!(s.is_success(), "{v}");
    assert_eq!(t.get_task(&done_task).await["owner"], A);
    assert_eq!(t.get_task(&dropped_task).await["owner"], A);
    assert_eq!(t.get_task(&dropped_task).await["status"], "dropped");

    for (task, status) in [(&done_task, "done"), (&dropped_task, "dropped")] {
        let before_events = events_of(&t, task).await.len();

        // Non-owner with take=false gets 400 invalid_transition (not 403 forbidden).
        let (s, v) = t.done(B, task, check(0)).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid_transition")),
            "{status} take=false: {v}"
        );
        assert!(
            v["message"].as_str().unwrap().contains(&format!(
                "{task} is {status}; only doing, review or blocked tasks can be done"
            )),
            "{status} take=false: {v}"
        );
        assert!(
            v["next"].as_str().unwrap().contains("it is closed already"),
            "{status} take=false: {v}"
        );
        assert!(
            v["next"]
                .as_str()
                .unwrap()
                .contains(&format!("task_update {task} status=open")),
            "{status} take=false: {v}"
        );

        // Non-owner with take=true gets 400 invalid_transition (not 409 claim_refused).
        let (s, v) = done_take(&t, B, task, check(0)).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (400, Some("invalid_transition")),
            "{status} take=true: {v}"
        );
        assert!(
            v["message"].as_str().unwrap().contains(&format!(
                "{task} is {status}; only doing, review or blocked tasks can be done"
            )),
            "{status} take=true: {v}"
        );
        assert!(
            v["next"].as_str().unwrap().contains("it is closed already"),
            "{status} take=true: {v}"
        );
        assert!(
            v["next"]
                .as_str()
                .unwrap()
                .contains(&format!("task_update {task} status=open")),
            "{status} take=true: {v}"
        );

        // Stale version still returns 409 version_conflict before the closed check.
        let (s, v) = t
            .call(
                "POST",
                &format!("/v1/tasks/{task}/done"),
                Some(B),
                Some(json!({ "agent": B, "version": 999, "evidence": check(0) })),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (409, Some("version_conflict")),
            "{status} stale version: {v}"
        );

        let after = t.get_task(task).await;
        assert_eq!(
            (after["status"].as_str(), after["owner"].as_str()),
            (Some(status), Some(A)),
            "{after}"
        );
        assert_eq!(events_of(&t, task).await.len(), before_events);
    }

    // Active states owned by running agent A keep 403 forbidden (take=false) and
    // 409 claim_refused (take=true).
    for status in [TaskStatus::Doing, TaskStatus::Review, TaskStatus::Blocked] {
        let active = task_in(&t, status).await;
        let (s, v) = t.done(B, &active, check(0)).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (403, Some("forbidden")),
            "{status:?} take=false: {v}"
        );
        let (s, v) = done_take(&t, B, &active, check(0)).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (409, Some("claim_refused")),
            "{status:?} take=true: {v}"
        );
    }
}

#[tokio::test]
async fn done_clears_caller_blocked_reason_on_unowned_task() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 1).await;
    t.register(B, Some(REPO), None).await;
    let bearer = format!("Bearer {}", t.user_token);

    // 1. Unowned blocked task where the caller itself set blocked_reason and no ask,
    //    holding blocker, or future not_before applies: task_done claims and closes it,
    //    clearing blocked_reason (even while the caller already holds another doing task).
    let active = t.task(B, "factory", "Already doing").await;
    assert!(t.claim(B, &active).await.0.is_success());
    let self_blocked = t.task(A, "factory", "Unowned self-blocked").await;
    let (s, v) = t
        .patch(
            B,
            &self_blocked,
            json!({ "status": "blocked", "blocked_reason": "waiting on external check" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    assert!(v["owner"].is_null(), "{v}");
    let (s, v) = t.done(B, &self_blocked, check(0)).await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(
        (
            v["status"].as_str(),
            v["owner"].as_str(),
            v["blocked_reason"].is_null()
        ),
        (Some("done"), Some(B), true),
        "{v}"
    );
    let types: Vec<String> = events_of(&t, &self_blocked)
        .await
        .into_iter()
        .map(|(k, _)| k)
        .filter(|k| k == "task_claimed" || k == "task_done" || k == "task_taken")
        .collect();
    assert_eq!(types, vec!["task_claimed", "task_done"]);

    // 2. Unowned self-blocked task with an open ask: refused naming the ask and keeping
    //    blocked_reason; once the ask is answered, task_done succeeds and clears it.
    let with_ask = t.task(A, "factory", "Unowned self-blocked with ask").await;
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(B),
            Some(json!({
                "agent": B, "board": "factory", "task": with_ask, "kind": "decision",
                "question": "Proceed?", "options": ["yes", "no"],
            })),
        )
        .await;
    let (s, v) = t
        .patch(
            B,
            &with_ask,
            json!({
                "status": "blocked",
                "blocked_reason": format!("waiting on ask #{}", ask["id"]),
            }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.done(B, &with_ask, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains(&format!("ask #{}", ask["id"])),
        "{v}"
    );
    let kept = t.get_task(&with_ask).await;
    assert_eq!(
        (
            kept["status"].as_str(),
            kept["owner"].is_null(),
            kept["blocked_reason"].is_string()
        ),
        (Some("blocked"), true, true),
        "{kept}"
    );
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/asks/{}/answer", ask["id"]),
            &[("authorization", bearer.as_str())],
            Some(json!({ "answer": "yes" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t.done(B, &with_ask, check(0)).await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(
        (
            v["status"].as_str(),
            v["owner"].as_str(),
            v["blocked_reason"].is_null()
        ),
        (Some("done"), Some(B), true),
        "{v}"
    );

    // 3. Unowned self-blocked task still enforces undone blockers and future not_before.
    let gate = t.task(A, "factory", "Open gate").await;
    let gated = t.task(A, "factory", "Self-blocked with blocker").await;
    assert!(
        t.patch(
            B,
            &gated,
            json!({
                "status": "blocked",
                "blocked_reason": "self hold",
                "blockers": [gate],
            }),
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t.done(B, &gated, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&gate), "{v}");
    let kept = t.get_task(&gated).await;
    assert_eq!(
        (
            kept["status"].as_str(),
            kept["owner"].is_null(),
            kept["blocked_reason"].as_str()
        ),
        (Some("blocked"), true, Some("self hold")),
        "{kept}"
    );

    let later = super::iso(super::start() + TimeDelta::days(1));
    let deferred = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Self-blocked future", "not_before": later }),
        )
        .await;
    assert!(
        t.patch(
            B,
            &deferred,
            json!({ "status": "blocked", "blocked_reason": "defer hold" }),
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t.done(B, &deferred, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("waits until"),
        "{v}"
    );
    let kept = t.get_task(&deferred).await;
    assert_eq!(
        (
            kept["status"].as_str(),
            kept["owner"].is_null(),
            kept["blocked_reason"].as_str()
        ),
        (Some("blocked"), true, Some("defer hold")),
        "{kept}"
    );

    // 4. When B overwrites A's blocked_reason on an unowned task, A is refused while B
    //    (who last set it) can close it and clear blocked_reason.
    let overwritten = t.task(A, "factory", "Overwritten blocked_reason").await;
    assert!(
        t.patch(
            A,
            &overwritten,
            json!({ "status": "blocked", "blocked_reason": "A hold" }),
        )
        .await
        .0
        .is_success()
    );
    assert!(
        t.patch(
            B,
            &overwritten,
            json!({ "status": "blocked", "blocked_reason": "B hold" }),
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t.done(A, &overwritten, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("\"B hold\""), "{v}");
    let (s, v) = t.done(B, &overwritten, check(0)).await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(
        (
            v["status"].as_str(),
            v["owner"].as_str(),
            v["blocked_reason"].is_null()
        ),
        (Some("done"), Some(B), true),
        "{v}"
    );
}

#[tokio::test]
async fn list_tasks_filters_by_comma_separated_statuses_with_accurate_pagination() {
    let t = setup().await;
    t.set_parallel_tasks("factory", 2).await;
    let open_p1 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Alpha open p1", "priority": "p1" }),
        )
        .await;
    let doing_p1 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Alpha doing p1", "priority": "p1" }),
        )
        .await;
    let blocked_p2 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Alpha blocked p2", "priority": "p2" }),
        )
        .await;
    let review_p1 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Alpha review p1", "priority": "p1" }),
        )
        .await;
    let done_p1 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Alpha done p1", "priority": "p1" }),
        )
        .await;
    let dropped_p2 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Alpha dropped p2", "priority": "p2" }),
        )
        .await;
    let open_p3 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Beta open p3", "priority": "p3" }),
        )
        .await;

    // Move tasks into their target statuses.
    t.ok(
        "POST",
        &format!("/v1/tasks/{doing_p1}/claim"),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{blocked_p2}/claim"),
        Some(B),
        Some(json!({ "agent": B })),
    )
    .await;
    let (s, v) = t
        .patch(
            B,
            &blocked_p2,
            json!({ "status": "blocked", "blocked_reason": "waiting" }),
        )
        .await;
    assert_eq!(s, 200, "{v}");
    t.ok(
        "POST",
        &format!("/v1/tasks/{review_p1}/claim"),
        Some(B),
        Some(json!({ "agent": B })),
    )
    .await;
    let (s, v) = t.patch(B, &review_p1, json!({ "status": "review" })).await;
    assert_eq!(s, 200, "{v}");
    let claimed_done = t
        .ok(
            "POST",
            &format!("/v1/tasks/{done_p1}/claim"),
            Some(B),
            Some(json!({ "agent": B })),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{done_p1}/done"),
        Some(B),
        Some(json!({
            "agent": B,
            "version": claimed_done["version"],
            "evidence": [{ "kind": "commit", "value": "abc1234" }]
        })),
    )
    .await;
    let (s, v) = t
        .patch(
            A,
            &dropped_p2,
            json!({ "status": "dropped", "reason": "superseded" }),
        )
        .await;
    assert_eq!(s, 200, "{v}");

    let expected = vec![
        open_p1.clone(),
        doing_p1.clone(),
        blocked_p2.clone(),
        open_p3.clone(),
    ];
    let matched = listed(
        &t.ok(
            "GET",
            "/v1/tasks?board=factory&status=open,doing,blocked",
            None,
            None,
        )
        .await,
    );
    assert_eq!(matched, expected);

    // Duplicates and whitespace around commas normalize cleanly.
    let deduped = listed(
        &t.ok(
            "GET",
            "/v1/tasks?board=factory&status=open,%20doing,%20open",
            None,
            None,
        )
        .await,
    );
    assert_eq!(
        deduped,
        vec![open_p1.clone(), doing_p1.clone(), open_p3.clone()]
    );

    // Pagination with limit + after walks every matching task once in list order.
    let mut paged = Vec::new();
    loop {
        let after = paged
            .last()
            .map(|id| format!("&after={id}"))
            .unwrap_or_default();
        let page = listed(
            &t.ok(
                "GET",
                &format!("/v1/tasks?board=factory&status=open,doing,blocked&limit=2{after}"),
                None,
                None,
            )
            .await,
        );
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 2);
        paged.extend(page);
    }
    assert_eq!(paged, expected);

    // Combines cleanly with closed=false and q search.
    let open_only = listed(
        &t.ok(
            "GET",
            "/v1/tasks?board=factory&status=open,done&closed=false",
            None,
            None,
        )
        .await,
    );
    assert_eq!(open_only, vec![open_p1.clone(), open_p3.clone()]);

    let searched = listed(
        &t.ok(
            "GET",
            "/v1/tasks?board=factory&status=open,doing,blocked&q=alpha",
            None,
            None,
        )
        .await,
    );
    assert_eq!(
        searched,
        vec![open_p1.clone(), doing_p1.clone(), blocked_p2.clone()]
    );

    // Invalid or empty entries fail with 400 invalid and a clear message.
    for (bad, needle) in [
        ("open,bogus", "bogus"),
        ("bogus", "bogus"),
        ("", "invalid status"),
        ("open,", "invalid status"),
        (",open", "invalid status"),
        ("open,,doing", "invalid status"),
    ] {
        let (status, code, body) = t
            .fail(
                "GET",
                &format!("/v1/tasks?board=factory&status={bad}"),
                None,
                None,
            )
            .await;
        assert_eq!((status, code.as_str()), (400, "invalid"), "{bad}: {body}");
        let msg = body["message"].as_str().unwrap_or_default();
        assert!(
            msg.contains(needle) && msg.contains("open, doing, blocked, review, done, dropped"),
            "{bad}: {body}"
        );
    }
}

#[tokio::test]
async fn list_tasks_status_ready_matches_ready_true_and_rejects_conflicts() {
    let t = setup().await;

    let ready_task = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Ready task", "priority": "p1" }),
        )
        .await;
    let blocker = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Blocker task", "priority": "p2" }),
        )
        .await;
    let blocked_by_dep = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Blocked by dep",
                "blockers": [blocker],
            }),
        )
        .await;
    let doing_task = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Doing task", "priority": "p1" }),
        )
        .await;
    let (s, v) = t.claim(A, &doing_task).await;
    assert_eq!(s, 200, "{v}");
    let proposal_task = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: wait for verdict",
                "auto": false,
            }),
        )
        .await;

    let by_ready_true = listed(
        &t.ok("GET", "/v1/tasks?board=factory&ready=true", None, None)
            .await,
    );
    let by_status_ready = listed(
        &t.ok("GET", "/v1/tasks?board=factory&status=ready", None, None)
            .await,
    );
    let by_both = listed(
        &t.ok(
            "GET",
            "/v1/tasks?board=factory&status=ready&ready=true",
            None,
            None,
        )
        .await,
    );
    assert_eq!(by_ready_true, vec![ready_task.clone(), blocker.clone()]);
    assert_eq!(by_status_ready, by_ready_true);
    assert_eq!(by_both, by_ready_true);
    assert!(!by_status_ready.contains(&blocked_by_dep));
    assert!(!by_status_ready.contains(&doing_task));
    assert!(!by_status_ready.contains(&proposal_task));

    // Combining status=ready with stored statuses or ready=false fails with 400 invalid.
    for (query, needle) in [
        ("status=ready,doing", "cannot combine"),
        ("status=open,ready", "cannot combine"),
        ("status=ready&ready=false", "conflicts with ready=false"),
    ] {
        let (status, code, body) = t
            .fail(
                "GET",
                &format!("/v1/tasks?board=factory&{query}"),
                None,
                None,
            )
            .await;
        assert_eq!((status, code.as_str()), (400, "invalid"), "{query}: {body}");
        let msg = body["message"].as_str().unwrap_or_default();
        assert!(msg.contains(needle), "{query}: {body}");
        assert!(
            !body["next"].as_str().unwrap_or_default().is_empty(),
            "{query}: {body}"
        );
    }
}

#[tokio::test]
async fn claim_with_accept_atomically_accepts_for_non_proposer_and_refuses_proposer() {
    let t = T::new();
    let c = "t3:ccc";
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.register(c, None, None).await;
    t.board("factory", &[]).await;
    t.set_parallel_tasks("factory", 2).await;

    let prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: highlight unaccepted proposals",
                "body": "Proposal: show a clear banner on unaccepted proposals."
            }),
        )
        .await;

    // Ordinary claim (without accept) refuses and names --accept / accept=true and approved accept.
    let (s, v) = t.claim(B, &prop).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains(&format!("board claim {prop} --accept --verdict")),
        "{v}"
    );
    assert!(
        next.contains(&format!("task_claim {prop} accept=true")),
        "{v}"
    );
    assert!(
        next.contains(&format!("board approved accept {prop}")),
        "{v}"
    );

    // Passing verdict without accept=true is refused with 400 invalid.
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{prop}/claim"),
            Some(B),
            Some(json!({ "agent": B, "verdict": "looks good" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    // Proposer self-accept via accept=true is refused with 403 forbidden (even with valid verdict)
    // and leaves auto=false with zero notes.
    for payload in [
        json!({ "agent": A, "accept": true, "verdict": "self-accepting" }),
        json!({ "agent": A, "accept": true }),
    ] {
        let (s, v) = t
            .call(
                "POST",
                &format!("/v1/tasks/{prop}/claim"),
                Some(A),
                Some(payload),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (403, Some("forbidden")),
            "{v}"
        );
        assert!(v["message"].as_str().unwrap().contains("proposer"), "{v}");
        let hint = v["next"].as_str().unwrap();
        assert!(
            hint.contains(&format!("board approved accept {prop}")),
            "{v}"
        );
        assert!(hint.contains("normal task"), "{v}");
    }
    let detail = t.ok("GET", &format!("/v1/tasks/{prop}"), None, None).await;
    assert_eq!(detail["task"]["auto"], json!(false));
    assert_eq!(detail["task"]["status"], json!("open"));
    assert_eq!(detail["notes"].as_array().unwrap().len(), 0);

    // Non-proposer with missing, blank, or non-accept verdict is refused with 400 invalid.
    for payload in [
        json!({ "agent": B, "accept": true }),
        json!({ "agent": B, "accept": true, "verdict": "   " }),
        json!({ "agent": B, "accept": true, "verdict": "verdict: decline — nope" }),
    ] {
        let (s, v) = t
            .call(
                "POST",
                &format!("/v1/tasks/{prop}/claim"),
                Some(B),
                Some(payload),
            )
            .await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid")),
            "{v}"
        );
    }
    let detail = t.ok("GET", &format!("/v1/tasks/{prop}"), None, None).await;
    assert_eq!(detail["task"]["auto"], json!(false));
    assert_eq!(detail["notes"].as_array().unwrap().len(), 0);

    // Non-proposer accept=true with plain verdict text atomically writes a `verdict: accept`
    // decision note, sets auto=true, and claims into doing.
    let (s, claimed) = t
        .call(
            "POST",
            &format!("/v1/tasks/{prop}/claim"),
            Some(B),
            Some(json!({
                "agent": B,
                "accept": true,
                "verdict": "reproduced live on main, size S"
            })),
        )
        .await;
    assert!(s.is_success(), "{claimed}");
    assert_eq!(
        (
            &claimed["status"],
            &claimed["owner"],
            &claimed["auto"],
            &claimed["proposal"],
        ),
        (&json!("doing"), &json!(B), &json!(true), &json!(false))
    );
    let detail = t.ok("GET", &format!("/v1/tasks/{prop}"), None, None).await;
    let notes = detail["notes"].as_array().unwrap();
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert_eq!(notes[0]["agent"], json!(B));
    assert_eq!(notes[0]["kind"], json!("decision"));
    assert_eq!(
        notes[0]["text"],
        json!("verdict: accept — reproduced live on main, size S")
    );
    let event_types: Vec<&str> = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["type"].as_str())
        .collect();
    assert!(event_types.contains(&"note_added"), "{event_types:?}");
    assert!(event_types.contains(&"task_updated"), "{event_types:?}");
    assert!(event_types.contains(&"task_claimed"), "{event_types:?}");

    // Existing `verdict: accept` prefix is preserved without doubling.
    let prop2 = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: already prefixed verdict",
                "body": "Proposal: test existing verdict prefix."
            }),
        )
        .await;
    let (s, claimed2) = t
        .call(
            "POST",
            &format!("/v1/tasks/{prop2}/claim"),
            Some(c),
            Some(json!({
                "agent": c,
                "accept": true,
                "verdict": "verdict: accept, size XS"
            })),
        )
        .await;
    assert!(s.is_success(), "{claimed2}");
    let detail2 = t.ok("GET", &format!("/v1/tasks/{prop2}"), None, None).await;
    assert_eq!(
        detail2["notes"][0]["text"],
        json!("verdict: accept, size XS")
    );
}

#[tokio::test]
async fn claim_with_accept_refuses_non_pending_tasks_and_rolls_back_on_claim_failure() {
    let t = T::new();
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.board("factory", &[]).await;

    // Ordinary (non-proposal) task refuses accept=true.
    let ordinary = t.task(A, "factory", "Ordinary task").await;
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{ordinary}/claim"),
            Some(B),
            Some(json!({ "agent": B, "accept": true, "verdict": "ok" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("not a pending proposal"),
        "{v}"
    );

    // Already-accepted proposal refuses accept=true.
    let accepted = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: already accepted",
                "body": "Proposal: already accepted."
            }),
        )
        .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{accepted}/notes"),
        Some(B),
        Some(json!({ "agent": B, "kind": "decision", "text": "verdict: accept" })),
    )
    .await;
    let (s, v) = t.patch(B, &accepted, json!({ "auto": true })).await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{accepted}/claim"),
            Some(B),
            Some(json!({ "agent": B, "accept": true, "verdict": "accept again" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("already accepted"),
        "{v}"
    );

    // Blocked unaccepted proposal refuses accept=true until moved to open.
    let blocked_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: parked blocked",
                "body": "Proposal: parked blocked."
            }),
        )
        .await;
    let (s, v) = t
        .patch(
            A,
            &blocked_prop,
            json!({ "status": "blocked", "blocked_reason": "waiting" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{blocked_prop}/claim"),
            Some(B),
            Some(json!({ "agent": B, "accept": true, "verdict": "ok" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert_eq!(t.get_task(&blocked_prop).await["auto"], json!(false));

    // Atomicity: when the claim fails due to an unfinished blocker, doing limit, or open ask,
    // no verdict note is written and auto stays false.
    let blocker = t.task(A, "factory", "Blocker").await;
    let gated = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: blocked by unfinished task",
                "body": "Proposal: waits on blocker.",
                "blockers": [blocker],
            }),
        )
        .await;
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{gated}/claim"),
            Some(B),
            Some(json!({ "agent": B, "accept": true, "verdict": "looks good" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let detail = t.ok("GET", &format!("/v1/tasks/{gated}"), None, None).await;
    assert_eq!(detail["task"]["auto"], json!(false));
    assert_eq!(detail["task"]["status"], json!("open"));
    assert_eq!(detail["notes"].as_array().unwrap().len(), 0);

    // Doing limit reached -> claim refused, zero notes, auto stays false.
    let (s, v) = t.claim(B, &ordinary).await;
    assert!(s.is_success(), "{v}");
    let prop_limit = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: doing limit check",
                "body": "Proposal: check doing limit rollback."
            }),
        )
        .await;
    let (s, v) = t
        .call(
            "POST",
            &format!("/v1/tasks/{prop_limit}/claim"),
            Some(B),
            Some(json!({ "agent": B, "accept": true, "verdict": "looks good" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let detail = t
        .ok("GET", &format!("/v1/tasks/{prop_limit}"), None, None)
        .await;
    assert_eq!(detail["task"]["auto"], json!(false));
    assert_eq!(detail["task"]["status"], json!("open"));
    assert_eq!(detail["notes"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn task_body_starting_like_proposal_without_prefix_is_refused() {
    let t = T::new();
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.board("factory", &[]).await;

    // Create refuses bodies starting with ^proposal\b (case-insensitive) without `Proposal:`
    // (when `proposal` is omitted), regardless of `auto`.
    for (body, auto) in [
        ("Proposal (found in x): cache builds", Some(false)),
        ("  \nProposal (found in x): cache builds", Some(true)),
        ("Proposal - dash", None),
        ("PROPOSAL - shouty", Some(false)),
    ] {
        let mut payload = json!({
            "agent": A,
            "board": "factory",
            "title": "Near-miss proposal",
            "body": body,
        });
        if let Some(a) = auto {
            payload["auto"] = json!(a);
        }
        let (s, v) = t.call("POST", "/v1/tasks", Some(A), Some(payload)).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (400, Some("invalid")),
            "body={body:?} auto={auto:?} -> {v}"
        );
        assert_eq!(
            v["next"].as_str(),
            Some(board_proto::PROPOSAL_PREFIX_HINT),
            "body={body:?} -> {v}"
        );
    }

    // Valid `Proposal:` body is still stored as a pending proposal.
    let prop_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Real proposal",
                "body": "Proposal: found in x — cache builds.",
            }),
        )
        .await;
    let prop = t.get_task(&prop_id).await;
    assert_eq!(
        (&prop["auto"], &prop["proposal"], &prop["ready"]),
        (&json!(false), &json!(true), &json!(false))
    );

    // Words that merely share the prefix ("Proposals for ...") stay plain tasks.
    let plain_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Roadmap list",
                "body": "Proposals for the Q2 roadmap.",
                "auto": false,
            }),
        )
        .await;
    let plain = t.get_task(&plain_id).await;
    assert_eq!(plain["proposal"], json!(false));

    // Update refuses malformed proposal bodies on non-auto tasks.
    let (s, v) = t
        .patch(
            A,
            &plain_id,
            json!({ "body": "Proposal (found in x): rewrite" }),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    assert_eq!(
        v["next"].as_str(),
        Some(board_proto::PROPOSAL_UPDATE_HINT),
        "{v}"
    );

    // Update also refuses flipping an auto=true task to auto=false with a malformed body.
    let auto_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Auto task",
                "body": "Normal work.",
                "auto": true,
            }),
        )
        .await;
    let (s, v) = t
        .patch(
            A,
            &auto_id,
            json!({ "auto": false, "body": "Proposal (found in x): demoted" }),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    // Reviewers rewriting accepted openings to "Proposal (accepted ...):" pass both in the
    // same PATCH that flips auto=true (with a non-proposer verdict note) and in later edits.
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop_id}/notes"),
        Some(B),
        Some(json!({ "agent": B, "kind": "decision", "text": "verdict: accept" })),
    )
    .await;
    let (s, accepted) = t
        .patch(
            B,
            &prop_id,
            json!({
                "auto": true,
                "body": "Proposal (accepted 2026-11-08): found in x — cache builds."
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{accepted}");
    assert_eq!(accepted["auto"], json!(true));
    assert_eq!(accepted["proposal"], json!(false));

    let (s, re_edited) = t
        .patch(
            B,
            &prop_id,
            json!({ "body": "Proposal (accepted, updated scope): cache builds." }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{re_edited}");

    // Feedback item bodies are reporters' text and remain exempt on creation and PATCH.
    let fb = t
        .ok(
            "POST",
            "/v1/feedback",
            Some(A),
            Some(json!({
                "about": "board",
                "text": "Proposal (from reporter): the CLI hung on retry"
            })),
        )
        .await;
    let fb_id = fb["task"]["id"].as_str().unwrap().to_owned();
    let (s, fb_patched) = t
        .patch(
            A,
            &fb_id,
            json!({
                "auto": false,
                "body": "Proposal (reporter text clarified): the CLI hung on retry"
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{fb_patched}");
}

#[tokio::test]
async fn parallel_tasks_and_pace_limit_refuse_claims_and_record_trail() {
    let t = setup().await;
    let c = "t3:gamma";
    t.register(c, Some(REPO), Some("main")).await;

    // Default parallel_tasks=1: A claims t1, B's claim of t2 is refused naming t1.
    let t1 = t.task(A, "factory", "First leaf").await;
    let t2 = t.task(B, "factory", "Second leaf").await;
    assert!(t.claim(A, &t1).await.0.is_success());

    let (s, v) = t.claim(B, &t2).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let msg = v["message"].as_str().unwrap();
    assert!(msg.contains(&t1), "refusal must name slot holder {t1}: {v}");
    assert!(msg.contains("1/1"), "refusal must carry numbers: {v}");

    // Trail Rule: claim_refusals records time, cause, agent, task, and kind='refused'.
    let rows: Vec<(String, String, i64, String, String)> = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            let mut stmt = cx
                .db
                .prepare("SELECT task, agent, at, cause, kind FROM claim_refusals ORDER BY id")?;
            let out = stmt
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(out)
        })
        .unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].0, t2);
    assert_eq!(rows[0].1, B);
    assert_eq!(rows[0].2, t.state.now().timestamp_millis());
    assert!(rows[0].3.contains(&t1), "{:?}", rows[0]);
    assert_eq!(rows[0].4, "refused");

    // Moving a blocked task to doing via PATCH is also gated and recorded.
    let parked = t.task(B, "factory", "Blocked task").await;
    assert!(
        t.patch(
            B,
            &parked,
            json!({ "status": "blocked", "blocked_reason": "waiting" })
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t.patch(B, &parked, json!({ "status": "doing" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&t1), "{v}");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM claim_refusals WHERE kind = 'refused'"),
        2
    );

    // Weekly pace limit: raise parallel_tasks to 2, set a reserve + weekly usage past the
    // day's soft throttle line so pace_limit becomes 1 -> B's claim of t2 is refused.
    t.set_parallel_tasks("factory", 2).await;
    let (s, v) = t
        .as_user("PUT", "/v1/usage/reserve", Some(json!({ "reserve": 10.0 })))
        .await;
    assert!(s.is_success(), "{v}");
    let reset = super::iso(t.state.now() + TimeDelta::days(2));
    // Anchor at 0.0% => daily line = 45.0%, soft throttle at 36.0%.
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(json!({
            "read_at": super::iso(t.state.now()),
            "seven_day": { "percent": 0.0, "resets_at": reset },
        })),
    )
    .await;
    t.advance(TimeDelta::hours(2));
    // 40.0% >= 36.0% (soft throttle) and < 45.0% (line) with 0 burn rate: pace_limit = 1 of 2.
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(json!({
            "read_at": super::iso(t.state.now()),
            "seven_day": { "percent": 40.0, "resets_at": reset },
        })),
    )
    .await;
    let (s, v) = t.claim(B, &t2).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&t1), "{v}");
    assert!(v["message"].as_str().unwrap().contains("pace limit"), "{v}");

    // At 50.0% >= 45.0% (daily line): pace_limit = 0, so even finishing t1 leaves 0 slots.
    assert!(t.done(A, &t1, check(0)).await.0.is_success());
    t.advance(TimeDelta::minutes(5));
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(json!({
            "read_at": super::iso(t.state.now()),
            "seven_day": { "percent": 50.0, "resets_at": reset },
        })),
    )
    .await;
    let (s, v) = t.claim(B, &t2).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("pace limit 0"),
        "{v}"
    );
}

#[tokio::test]
async fn task_with_child_in_doing_holds_no_slot() {
    let t = setup().await;
    let c = "t3:gamma";
    let d = "t3:delta";
    t.register(c, Some(REPO), Some("main")).await;
    t.register(d, Some(REPO), Some("main")).await;

    // parallel_tasks=1: A claims parent P.
    let parent = t.task(A, "factory", "Parent").await;
    assert!(t.claim(A, &parent).await.0.is_success());

    // B claims child C under P: P gains a child in doing and holds no slot, so C takes the 1 slot.
    let child1 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Child 1", "parent": parent }),
        )
        .await;
    let (s, v) = t.claim(B, &child1).await;
    assert!(
        s.is_success(),
        "claiming child of doing parent must pass: {v}"
    );

    // Now P and C1 are both in doing (1 leaf slot: C1). Claiming sibling C2 or unrelated X
    // is refused, naming C1 (and NOT P).
    let child2 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Child 2", "parent": parent }),
        )
        .await;
    let unrelated = t.task(A, "factory", "Unrelated").await;
    for candidate in [&child2, &unrelated] {
        let (s, v) = t.claim(c, candidate).await;
        assert_eq!(
            (s.as_u16(), v["code"].as_str()),
            (409, Some("claim_refused")),
            "{candidate}: {v}"
        );
        let msg = v["message"].as_str().unwrap();
        assert!(msg.contains(&child1), "must name leaf holder {child1}: {v}");
        assert!(
            !msg.contains(&parent),
            "parent with doing child holds no slot and must not be named: {v}"
        );
    }

    // Parking P and resuming P while C1 is still in doing succeeds (P holds 0 slots).
    assert!(
        t.patch(
            A,
            &parent,
            json!({ "status": "blocked", "blocked_reason": "waiting on child" })
        )
        .await
        .0
        .is_success()
    );
    let (s, v) = t.claim(A, &parent).await;
    assert!(
        s.is_success(),
        "resuming parent with child in doing adds 0 leaf slots: {v}"
    );

    // Raising parallel_tasks to 2 lets unrelated X claim the 2nd leaf slot, while Y is refused
    // naming C1 and X (not P).
    t.set_parallel_tasks("factory", 2).await;
    assert!(t.claim(c, &unrelated).await.0.is_success());
    let third = t.task(d, "factory", "Third leaf").await;
    let (s, v) = t.claim(d, &third).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let msg = v["message"].as_str().unwrap();
    assert!(msg.contains(&child1) && msg.contains(&unrelated), "{v}");
    assert!(!msg.contains(&parent), "{v}");
}

#[tokio::test]
async fn paused_board_refuses_claims_but_accepts_new_information_and_done() {
    let t = setup().await;
    t.board("board-feedback", &[]).await;
    let doing_task = t.task(A, "factory", "Already running").await;
    let open_task = t.task(B, "factory", "Waiting work").await;
    assert!(t.claim(A, &doing_task).await.0.is_success());

    // Pause the board.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "status": "paused" })),
        )
        .await;
    assert!(s.is_success(), "{v}");

    // Claiming an open task on a paused board is refused and recorded in claim_refusals.
    let (s, v) = t.claim(B, &open_task).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("paused"), "{v}");
    let refusal: (String, String, i64, String, String) = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            Ok(cx.db.query_row(
                "SELECT task, agent, at, cause, kind FROM claim_refusals ORDER BY id DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )?)
        })
        .unwrap();
    assert_eq!(refusal.0, open_task);
    assert_eq!(refusal.1, B);
    assert_eq!(refusal.2, t.state.now().timestamp_millis());
    assert!(refusal.3.contains("paused"), "{refusal:?}");
    assert_eq!(refusal.4, "refused");

    // New information and closing already-doing work always succeed on a paused board:
    // 1. task_add (without claim)
    let added = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(B),
            Some(json!({ "agent": B, "board": "factory", "title": "New finding task" })),
        )
        .await;
    assert_eq!(added["status"], "open");
    // 2. task_note (note, finding, decision)
    for kind in ["note", "finding", "decision"] {
        t.ok(
            "POST",
            &format!("/v1/tasks/{doing_task}/notes"),
            Some(A),
            Some(json!({ "agent": A, "kind": kind, "text": format!("Paused {kind}") })),
        )
        .await;
    }
    // 3. feedback
    t.ok(
        "POST",
        "/v1/feedback",
        Some(A),
        Some(json!({ "about": "board", "text": "Paused feedback report" })),
    )
    .await;
    // 4. ask_user
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "board": "factory",
            "task": doing_task,
            "agent": A,
            "kind": "decision",
            "question": "Proceed after pause?",
            "options": ["Yes", "No"],
        })),
    )
    .await;
    // 5. handoff_set
    t.ok(
        "PUT",
        &format!("/v1/agents/{A}/handoff"),
        Some(A),
        Some(json!({ "now": "paused mid-turn", "next": "finish checks", "blockers": "" })),
    )
    .await;
    // 6. task_done of a task already in doing
    let (s, done) = t.done(A, &doing_task, check(0)).await;
    assert!(s.is_success(), "{done}");
    assert_eq!(done["status"], "done");
}

#[tokio::test]
async fn task_add_claim_true_holds_claim_and_stores_open_on_full_and_paused_boards() {
    let t = setup().await;
    let first = t.task(A, "factory", "Slot holder").await;
    assert!(t.claim(A, &first).await.0.is_success());

    // 1. Full board (parallel_tasks=1): B's task_add claim=true succeeds, stores open, reports
    //    claim_held, and leaves a Trail Rule record.
    let held_full = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(B),
            Some(json!({
                "agent": B,
                "board": "factory",
                "title": "Queued while full",
                "claim": true,
            })),
        )
        .await;
    let full_id = held_full["id"].as_str().unwrap().to_owned();
    assert_eq!(held_full["status"], "open", "{held_full}");
    assert_eq!(held_full["owner"], Value::Null, "{held_full}");
    assert_eq!(held_full["ready"], true, "{held_full}");
    let full_reason = held_full["claim_held"]
        .as_str()
        .expect("claim_held must report why the claim was held");
    assert!(full_reason.contains(&first), "{held_full}");
    assert!(full_reason.contains("parallel_tasks"), "{held_full}");

    let events = events_of(&t, &full_id).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, "task_created");
    assert_eq!(events[0].1["claim_requested"], true);
    assert_eq!(events[0].1["claim_held"], full_reason);
    assert!(events[0].1.get("claimed").is_none());

    // 2. Paused board: task_add claim=true succeeds even for an agent already in doing, stores
    //    open, reports claim_held, and records the held claim.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "status": "paused" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let held_paused = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "title": "Queued while paused",
                "claim": true,
            })),
        )
        .await;
    let paused_id = held_paused["id"].as_str().unwrap().to_owned();
    assert_eq!(held_paused["status"], "open", "{held_paused}");
    assert_eq!(held_paused["owner"], Value::Null, "{held_paused}");
    let paused_reason = held_paused["claim_held"]
        .as_str()
        .expect("claim_held must report pause");
    assert!(paused_reason.contains("paused"), "{held_paused}");

    // Trail Rule: both held claims recorded in claim_refusals with time, cause, agent, task.
    let held_rows: Vec<(String, String, i64, String, String)> = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            let mut stmt = cx.db.prepare(
                "SELECT task, agent, at, cause, kind FROM claim_refusals \
                 WHERE kind = 'held' ORDER BY id",
            )?;
            let out = stmt
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(out)
        })
        .unwrap();
    assert_eq!(held_rows.len(), 2, "{held_rows:?}");
    assert_eq!(
        (&held_rows[0].0, &held_rows[0].1, &held_rows[0].4),
        (&full_id, &B.to_owned(), &"held".to_owned())
    );
    assert!(held_rows[0].3.contains(&first), "{:?}", held_rows[0]);
    assert_eq!(
        (&held_rows[1].0, &held_rows[1].1, &held_rows[1].4),
        (&paused_id, &A.to_owned(), &"held".to_owned())
    );
    assert!(held_rows[1].3.contains("paused"), "{:?}", held_rows[1]);

    // Held claims are not counted as refused claims in stats.
    let stats = t.ok("GET", "/v1/stats?days=1", None, None).await;
    assert_eq!(stats["claims_refused"], 0, "{stats}");
}

#[tokio::test]
async fn user_token_override_limit_passes_one_claim_and_agent_token_cannot_set_it() {
    let t = setup().await;
    let c = "t3:gamma";
    t.register(c, Some(REPO), Some("main")).await;

    let t1 = t.task(A, "factory", "First").await;
    let t2 = t.task(B, "factory", "Second").await;
    let t3 = t.task(c, "factory", "Third").await;

    // An agent token can never set override_limit, even when a slot is free.
    let (code, err, v) = t
        .fail(
            "POST",
            &format!("/v1/tasks/{t1}/claim"),
            Some(A),
            Some(json!({ "agent": A, "override_limit": true })),
        )
        .await;
    assert_eq!((code, err.as_str()), (403, "forbidden"), "{v}");

    // Fill the 1 slot with t1.
    assert!(t.claim(A, &t1).await.0.is_success());

    // Ordinary claim of t2 is refused.
    let (s, v) = t.claim(B, &t2).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );

    // User token with override_limit=true lets B's one claim of t2 pass over parallel_tasks=1.
    let bearer = format!("Bearer {}", t.user_token);
    let (s, claimed) = t
        .send(
            "POST",
            &format!("/v1/tasks/{t2}/claim"),
            &[("authorization", bearer.as_str()), ("x-board-agent", B)],
            Some(json!({ "agent": B, "override_limit": true })),
        )
        .await;
    assert!(s.is_success(), "{claimed}");
    assert_eq!(claimed["status"], "doing");
    assert_eq!(claimed["owner"], B);
    let events = events_of(&t, &t2).await;
    let claim_ev = events
        .iter()
        .find(|(ty, _)| ty == "task_claimed")
        .expect("task_claimed event");
    assert_eq!(claim_ev.1["override_limit"], true);

    // Override applies to one claim only: C's claim of t3 without override is refused naming t1, t2.
    let (s, v) = t.claim(c, &t3).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let msg = v["message"].as_str().unwrap();
    assert!(msg.contains(&t1) && msg.contains(&t2), "{v}");
}

#[tokio::test]
async fn approved_take_and_approved_accept_enforce_pause_and_limit_and_record_refusals() {
    let t = setup().await;
    // Create a scoped --approver device token (not a full --user token) to cover both paths.
    let created = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mac-approver", "approver": true })),
        )
        .await;
    assert!(created.0.is_success(), "{:?}", created);
    let approver_bearer = format!("Bearer {}", created.1["token"].as_str().unwrap());
    let approver_b = [
        ("authorization", approver_bearer.as_str()),
        ("x-board-agent", B),
    ];

    let holder = t.task(A, "factory", "Holds the 1 slot").await;
    let open_task = t.task(A, "factory", "Second task for approved-take").await;
    let proposal = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: test approved-accept gate",
                "body": "Proposal: verify pause and limit gate on approved-accept",
                "priority": "p2",
            }),
        )
        .await;
    let proposal_no_claim = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: accept without claim while paused",
                "body": "Proposal: stays open when accepted without claim on paused board",
                "priority": "p2",
            }),
        )
        .await;

    // 1. Full board (parallel_tasks=1, holder in doing):
    assert!(t.claim(A, &holder).await.0.is_success());

    // approved-take on a non-doing task is refused with 409 claim_refused naming holder.
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{open_task}/approved-take"),
            &approver_b,
            Some(json!({ "said": "take it" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&holder), "{v}");

    // approved-accept with claim=true is refused with 409 claim_refused naming holder and
    // leaves the proposal unaccepted (auto=false, status=open).
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{proposal}/approved-accept"),
            &approver_b,
            Some(json!({ "said": "accept and claim it", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&holder), "{v}");
    let unchanged = t.get_task(&proposal).await;
    assert_eq!(unchanged["status"], "open");
    assert_eq!(unchanged["auto"], false);

    // 2. Paused board: both approved-take (even on a task already in doing) and
    //    approved-accept(claim=true) are refused with 409 claim_refused naming paused.
    //    approved-accept(claim=false) still succeeds (keeps new decisions without starting work).
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "status": "paused" })),
        )
        .await;
    assert!(s.is_success(), "{v}");

    // Mark A idle so active-owner check would not mask the paused-board refusal.
    t.ok(
        "POST",
        &format!("/v1/agents/{A}/state"),
        Some(A),
        Some(json!({ "state": "idle" })),
    )
    .await;

    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{holder}/approved-take"),
            &approver_b,
            Some(json!({ "said": "take holder while paused" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("paused"), "{v}");

    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{proposal}/approved-accept"),
            &approver_b,
            Some(json!({ "said": "accept and claim while paused", "claim": true })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("paused"), "{v}");

    let (s, accepted) = t
        .send(
            "POST",
            &format!("/v1/tasks/{proposal_no_claim}/approved-accept"),
            &approver_b,
            Some(json!({ "said": "accept without claiming", "claim": false })),
        )
        .await;
    assert!(s.is_success(), "{accepted}");
    assert_eq!(accepted["status"], "open");
    assert_eq!(accepted["auto"], true);

    // Trail Rule: all 4 refusals (2 take_refused, 2 refused) are recorded in claim_refusals.
    let rows: Vec<(String, String, i64, String, String)> = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            let mut stmt = cx
                .db
                .prepare("SELECT task, agent, at, cause, kind FROM claim_refusals ORDER BY id")?;
            let out = stmt
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(out)
        })
        .unwrap();
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(
        (&rows[0].0, &rows[0].1, &rows[0].4),
        (&open_task, &B.to_owned(), &"take_refused".to_owned())
    );
    assert!(rows[0].3.contains(&holder), "{:?}", rows[0]);
    assert_eq!(
        (&rows[1].0, &rows[1].1, &rows[1].4),
        (&proposal, &B.to_owned(), &"refused".to_owned())
    );
    assert!(rows[1].3.contains(&holder), "{:?}", rows[1]);
    assert_eq!(
        (&rows[2].0, &rows[2].1, &rows[2].4),
        (&holder, &B.to_owned(), &"take_refused".to_owned())
    );
    assert!(rows[2].3.contains("paused"), "{:?}", rows[2]);
    assert_eq!(
        (&rows[3].0, &rows[3].1, &rows[3].4),
        (&proposal, &B.to_owned(), &"refused".to_owned())
    );
    assert!(rows[3].3.contains("paused"), "{:?}", rows[3]);

    // 3. After resuming the full board, approved-take on `holder` (already in `doing` with A
    //    idle) transfers the existing slot rather than consuming a new one, matching `take`.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "status": "active" })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let (s, taken) = t
        .send(
            "POST",
            &format!("/v1/tasks/{holder}/approved-take"),
            &approver_b,
            Some(json!({ "said": "take over the doing task now" })),
        )
        .await;
    assert!(s.is_success(), "{taken}");
    assert_eq!(taken["status"], "doing");
    assert_eq!(taken["owner"], B);
}

#[tokio::test]
async fn user_session_patch_to_doing_records_claim_refusal_trail() {
    let t = setup().await;
    let first = t.task(A, "factory", "Holds slot").await;
    let parked = t.task(B, "factory", "Parked in review").await;

    // Move `parked` to doing -> review while a slot is available.
    assert!(t.claim(B, &parked).await.0.is_success());
    let ver = t.get_task(&parked).await["version"].as_i64().unwrap();
    t.ok(
        "PATCH",
        &format!("/v1/tasks/{parked}"),
        Some(B),
        Some(json!({ "agent": B, "version": ver, "status": "review" })),
    )
    .await;

    // Now A takes the 1 slot on factory.
    assert!(t.claim(A, &first).await.0.is_success());

    // User session (no X-Board-Agent header -> resolve_task_actor returns None) tries to
    // move `parked` to doing via PATCH with `owner: B` on the full board.
    let ver = t.get_task(&parked).await["version"].as_i64().unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{parked}"),
            Some(json!({ "version": ver, "status": "doing", "owner": B })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );

    // Pause the board and retry via user session: also refused and recorded.
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "status": "paused" })),
        )
        .await;
    assert!(s.is_success(), "{v}");

    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{parked}"),
            Some(json!({ "version": ver, "status": "doing", "owner": B })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );

    let rows: Vec<(String, String, i64, String, String)> = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            let mut stmt = cx
                .db
                .prepare("SELECT task, agent, at, cause, kind FROM claim_refusals ORDER BY id")?;
            let out = stmt
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(out)
        })
        .unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        (&rows[0].0, &rows[0].1, &rows[0].4),
        (&parked, &B.to_owned(), &"refused".to_owned())
    );
    assert!(rows[0].2 > 0 && rows[0].3.contains(&first), "{:?}", rows[0]);
    assert_eq!(
        (&rows[1].0, &rows[1].1, &rows[1].4),
        (&parked, &B.to_owned(), &"refused".to_owned())
    );
    assert!(
        rows[1].2 > 0 && rows[1].3.contains("paused"),
        "{:?}",
        rows[1]
    );
}

#[tokio::test]
async fn doing_limit_excludes_ancestors_when_claiming_descendants() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 1).await;
    let grandparent = t.task(A, "factory", "Grandparent epic").await;
    let parent = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Parent task", "parent": grandparent }),
        )
        .await;
    let child1 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Child 1", "parent": parent }),
        )
        .await;
    let child2 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Child 2", "parent": parent }),
        )
        .await;
    let unrelated = t.task(A, "factory", "Unrelated task").await;

    // 1. Claiming grandparent -> parent -> child1 succeeds under max_doing_per_agent = 1
    //    because each already-doing task is an ancestor of the next claimed task.
    assert!(t.claim(A, &grandparent).await.0.is_success());

    // Claiming an unrelated task while grandparent is in doing is still refused.
    let (s, v) = t.claim(A, &unrelated).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&grandparent), "{v}");

    let (s, v) = t.claim(A, &parent).await;
    assert!(
        s.is_success(),
        "claiming child while parent is in doing: {v}"
    );
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(A))
    );

    let (s, v) = t.claim(A, &child1).await;
    assert!(
        s.is_success(),
        "claiming grandchild while ancestors are in doing: {v}"
    );
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(A))
    );

    // 2. A sibling child is still refused while child1 is in doing (and the message names
    //    only child1, not the excluded ancestors).
    let (s, v) = t.claim(A, &child2).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let msg = v["message"].as_str().unwrap();
    assert!(msg.contains(&child1), "{v}");
    assert!(!msg.contains(&parent) && !msg.contains(&grandparent), "{v}");

    // 3. Once child1 is parked in review, claiming child2 succeeds, and resuming child1
    //    after finishing child2 also succeeds while parent & grandparent remain in doing.
    assert!(
        t.patch(A, &child1, json!({ "status": "review" }))
            .await
            .0
            .is_success()
    );
    let (s, v) = t.claim(A, &child2).await;
    assert!(s.is_success(), "claiming sibling after parking child1: {v}");
    assert!(t.done(A, &child2, check(0)).await.0.is_success());

    // Resume parked child1 via claim while parent & grandparent stay in doing.
    let (s, v) = t.claim(A, &child1).await;
    assert!(
        s.is_success(),
        "resuming parked child while ancestors in doing: {v}"
    );
    assert!(t.done(A, &child1, check(0)).await.0.is_success());

    // 4. Create-with-claim under a doing parent succeeds; unrelated create-with-claim refuses.
    let created_child = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "title": "Claimed on create child",
                "parent": parent,
                "claim": true,
            })),
        )
        .await;
    let created_child_id = created_child["id"].as_str().unwrap().to_owned();
    assert_eq!(created_child["status"], "doing", "{created_child}");
    assert!(t.done(A, &created_child_id, check(0)).await.0.is_success());

    let (code, err, v) = t
        .fail(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "title": "Unrelated claimed on create",
                "claim": true,
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");

    // 5. Handing a parked child into doing for the parent's owner via user PATCH (owner != caller)
    //    succeeds, while handing a parked unrelated task into doing for that owner refuses.
    let child3 = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Child 3", "parent": parent }),
        )
        .await;
    assert!(
        t.patch(
            A,
            &child3,
            json!({ "status": "blocked", "blocked_reason": "waiting for handover" })
        )
        .await
        .0
        .is_success()
    );
    let ver3 = t.get_task(&child3).await["version"].clone();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{child3}"),
            Some(json!({ "version": ver3, "status": "doing", "owner": A })),
        )
        .await;
    assert!(
        s.is_success(),
        "user handover of child to parent owner: {v}"
    );
    assert!(t.done(A, &child3, check(0)).await.0.is_success());

    assert!(
        t.patch(
            A,
            &unrelated,
            json!({ "status": "blocked", "blocked_reason": "waiting for handover" })
        )
        .await
        .0
        .is_success()
    );
    let ver_unrel = t.get_task(&unrelated).await["version"].clone();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{unrelated}"),
            Some(json!({ "version": ver_unrel, "status": "doing", "owner": A })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
}

#[tokio::test]
async fn doing_limit_excludes_non_direct_grandparent_in_doing() {
    let t = setup_with(|c| c.defaults.max_doing_per_agent = 1).await;
    // Allow 2 leaf slots on the board so we isolate check_doing_limit from board_limit_hold
    // when the intermediate parent is not in doing.
    t.set_parallel_tasks("factory", 2).await;
    let grandparent = t.task(A, "factory", "Grandparent").await;
    let middle = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Middle", "parent": grandparent }),
        )
        .await;
    let grandchild = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Grandchild", "parent": middle }),
        )
        .await;
    let unrelated = t.task(A, "factory", "Unrelated").await;

    assert!(t.claim(A, &grandparent).await.0.is_success());
    // Middle stays open; grandchild still has grandparent as an ancestor.
    let (s, v) = t.claim(A, &grandchild).await;
    assert!(
        s.is_success(),
        "claiming grandchild with grandparent in doing: {v}"
    );
    assert_eq!(
        (v["status"].as_str(), v["owner"].as_str()),
        (Some("doing"), Some(A))
    );

    // An unrelated task is still refused.
    let (s, v) = t.claim(A, &unrelated).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
}

#[tokio::test]
async fn patch_open_to_review_claims_atomically_and_enforces_claim_guards() {
    use crate::clock::Clock as _;

    let t = setup().await;
    t.register(B, Some(REPO), Some("main")).await;

    // 1. Primary task already occupies A's doing slot (max_doing_per_agent = 1) and the
    //    board's parallel_tasks = 1 limit, and even when the board is paused: parking an
    //    unowned open sibling task directly in `review` succeeds atomically in one PATCH,
    //    clears icebox `cooled_at`, sets `doing_since`, joins the board, and emits
    //    `task_claimed` (previous_owner: null) followed by `task_updated` (open -> review).
    t.set_parallel_tasks("factory", 1).await;
    let primary = t.task(A, "factory", "Primary task").await;
    assert_eq!(t.claim(A, &primary).await.0.as_u16(), 200);
    let sibling = t.task(B, "factory", "Sibling task in same PR").await;
    // Cool sibling into icebox first to verify open -> review clears cooled_at.
    assert_eq!(
        t.patch(B, &sibling, json!({ "cooled": true }))
            .await
            .0
            .as_u16(),
        200
    );
    let (ps, pv) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "paused": true })),
        )
        .await;
    assert_eq!(ps.as_u16(), 200, "{pv}");

    let (s, v) = t.patch(A, &sibling, json!({ "status": "review" })).await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["status"], "review");
    assert_eq!(v["owner"], A);
    assert_eq!(v["cooled_at"], Value::Null);
    assert_eq!(
        t.count(&format!(
            "SELECT COUNT(*) FROM tasks WHERE id = '{sibling}' AND doing_since IS NOT NULL"
        )),
        1,
        "open -> review must record doing_since"
    );

    let (_, detail) = t
        .call(
            "GET",
            &format!("/v1/tasks/{sibling}?detailed=true"),
            Some(A),
            None,
        )
        .await;
    let evs: Vec<(&str, &str)> = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| {
            let ty = e["type"].as_str()?;
            matches!(ty, "task_claimed" | "task_updated").then_some((ty, e["actor"].as_str()?))
        })
        .collect();
    // Last two status-related events must be task_claimed followed by task_updated by A.
    let tail = &evs[evs.len() - 2..];
    assert_eq!(
        tail,
        &[("task_claimed", A), ("task_updated", A)],
        "{detail}"
    );
    let claimed_ev = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_claimed")
        .unwrap();
    assert!(
        claimed_ev["payload"]["previous_owner"].is_null(),
        "{claimed_ev}"
    );

    // Unpause for remaining sub-cases.
    assert_eq!(
        t.as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "paused": false }))
        )
        .await
        .0
        .as_u16(),
        200
    );

    // 2. Blocker guard: an open task blocked by `primary` (still `doing`) is refused,
    //    then succeeds once `primary` moves to `review` owned by A (ALONGSIDE_RULE).
    let blocked_by_primary = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Blocked by primary",
                "blockers": [primary],
            }),
        )
        .await;
    let (s, v) = t
        .patch(A, &blocked_by_primary, json!({ "status": "review" }))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("cannot move to review"),
        "{v}"
    );
    assert_eq!(
        t.patch(A, &primary, json!({ "status": "review" }))
            .await
            .0
            .as_u16(),
        200
    );
    let (s, v) = t
        .patch(A, &blocked_by_primary, json!({ "status": "review" }))
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["status"], "review");
    assert_eq!(v["owner"], A);

    // 3. Proposal guard: an unaccepted proposal cannot jump open -> review.
    let prop_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: skip verdict",
                "auto": false,
            }),
        )
        .await;
    let (s, v) = t.patch(B, &prop_id, json!({ "status": "review" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert_eq!(t.get_task(&prop_id).await["status"], "open");

    // 4. Future not_before guard: refused unless cleared in the same request.
    let future = (t.clock.now() + chrono::TimeDelta::hours(2)).to_rfc3339();
    let deferred = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Deferred task",
                "not_before": future,
            }),
        )
        .await;
    let (s, v) = t.patch(A, &deferred, json!({ "status": "review" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let (s, v) = t
        .patch(
            A,
            &deferred,
            json!({ "status": "review", "not_before": null }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["status"], "review");

    // 5. wait_for_device guard: refused unless cleared in the same request.
    let waiting_dev = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Waiting on mac",
                "wait_for_device": "mac",
            }),
        )
        .await;
    let (s, v) = t
        .patch(A, &waiting_dev, json!({ "status": "review" }))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    let (s, v) = t
        .patch(
            A,
            &waiting_dev,
            json!({ "status": "review", "wait_for_device": null }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["status"], "review");

    // 6. Open ask guard: an open task with an open ask cannot jump open -> review.
    let asked_task = t.task(A, "factory", "Task with open ask").await;
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "board": "factory",
            "agent": A,
            "task": asked_task,
            "kind": "decision",
            "question": "Proceed?",
            "options": ["Yes", "No"],
        })),
    )
    .await;
    let (s, v) = t.patch(A, &asked_task, json!({ "status": "review" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("waits on ask"),
        "{v}"
    );

    // 7. Active managed worker run guard: another agent cannot steal an open task while a
    //    managed worker run is active on it.
    let leased_task = t.task(A, "factory", "Leased to managed worker").await;
    t.ok(
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "origin": "managed",
            "kind": "worker",
            "state": "starting",
            "device": "mac",
            "board": "factory",
            "task_id": leased_task,
            "agent_id": "antigravity:run-open-review-guard",
            "runner": "acp",
            "title": "work leased_task",
        })),
    )
    .await;
    let (s, v) = t
        .patch(A, &leased_task, json!({ "status": "review" }))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );

    // 8. Handover & user-session rules: non-coordinator agent cannot assign another owner on
    //    open -> review (403); user session requires an explicit live owner (400 without, 200
    //    with).
    let handover_task = t.task(A, "factory", "Handover open to review").await;
    let (s, v) = t
        .patch(A, &handover_task, json!({ "status": "review", "owner": B }))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "{v}"
    );

    let ver = t.get_task(&handover_task).await["version"]
        .as_i64()
        .unwrap();
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{handover_task}"),
            Some(json!({ "version": ver, "status": "review" })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    let (s, v) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{handover_task}"),
            Some(json!({ "version": ver, "status": "review", "owner": B })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    assert_eq!(v["status"], "review");
    assert_eq!(v["owner"], B);

    // 9. Unowned blocked task still refuses direct blocked -> review without claiming first.
    let blocked_unowned = t.task(A, "factory", "Blocked unowned").await;
    assert_eq!(
        t.patch(
            A,
            &blocked_unowned,
            json!({ "status": "blocked", "blocked_reason": "waiting on external" })
        )
        .await
        .0
        .as_u16(),
        200
    );
    let (s, v) = t
        .patch(A, &blocked_unowned, json!({ "status": "review" }))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("nobody owns"),
        "{v}"
    );
}

#[tokio::test]
async fn owner_left_and_creator_stand_in_track_idle_and_ended_antigravity_sessions() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    let creator = "t3:creator";
    let agy = "antigravity:worker-idle";
    let agy_t3 = "t3:agy-idle-parent";
    let agy_child = "t3:agy-idle-child";
    t.register(creator, Some(REPO), Some("main")).await;
    t.register_as(agy, "antigravity", Some(REPO), Some("main"))
        .await;
    t.register_as(agy_t3, "antigravity", Some(REPO), Some("main"))
        .await;
    let child_reg = json!({
        "id": agy_child,
        "runtime": "antigravity",
        "device": "mac",
        "repo": REPO,
        "branch": "main",
        "native_ids": { "t3_thread": "agy-idle-child", "t3_parent": "agy-idle-parent" },
    });
    t.ok(
        "POST",
        "/v1/agents",
        Some(agy_child),
        Some(child_reg.clone()),
    )
    .await;

    let task_id = t.task(creator, "factory", "Standalone agy task").await;
    assert!(t.claim(agy, &task_id).await.0.is_success());

    // Mark both Antigravity sessions idle.
    for id in [agy, agy_t3] {
        t.ok(
            "POST",
            &format!("/v1/agents/{}/state", id.replace(':', "%3A")),
            Some(id),
            Some(json!({ "state": "idle" })),
        )
        .await;
    }

    let check_owner_left = |owner: &str| {
        let id: board_proto::AgentId = owner.parse().unwrap();
        t.state
            .db()
            .read(t.state.now(), t.state.settings(), |cx| {
                crate::ops::tasks::owner_left(cx, &id)
            })
            .unwrap()
    };

    // At 61m (past owner_left_secs, before owner_stale_after_secs): idle Antigravity session
    // still waits on user/CI, so owner_left is false.
    t.advance(TimeDelta::minutes(61));
    t.ok(
        "POST",
        "/v1/agents",
        Some(agy_child),
        Some(child_reg.clone()),
    )
    .await;
    assert!(!check_owner_left(agy));
    assert!(!check_owner_left(agy_t3));

    // Attach a live managed worker run to `creator` so interactive recovery does NOT apply
    // and only creator-only stand-in (requiring ended owner) or owner_stale can unlock takeover.
    let other_task = t.task(creator, "factory", "Creator managed work").await;
    t.ok(
        "POST",
        "/v1/runs",
        None,
        Some(json!({
            "task_id": other_task,
            "board": "factory",
            "kind": "worker",
            "origin": "managed",
            "device": "mac",
            "runner": "t3",
            "agent_id": creator,
            "state": "running",
        })),
    )
    .await;
    // Creator cannot stand in while standalone Antigravity owner is still freshly idle (<24h).
    let (s, v) = t
        .patch(creator, &task_id, json!({ "status": "open" }))
        .await;
    assert_eq!(s.as_u16(), 403, "fresh idle owner must remain guarded: {v}");

    // At 24h+ (past owner_stale_after_secs), BEFORE end_unseen runs:
    // - `agy` counts as owner_left immediately,
    // - `agy_t3` does NOT count as owner_left while `agy_child` is still at work!
    t.advance(TimeDelta::hours(23));
    t.register(creator, Some(REPO), Some("main")).await;
    t.ok("POST", "/v1/agents", Some(agy_child), Some(child_reg))
        .await;
    assert!(
        check_owner_left(agy),
        "abandoned idle Antigravity owner past owner_stale_after_secs must count as owner_left"
    );
    assert!(
        !check_owner_left(agy_t3),
        "idle Antigravity owner with delegated child at work must not count as owner_left"
    );

    // Running end_unseen ends `agy` (leaving `agy_t3` idle); creator stand-in works at once.
    assert_eq!(t.end_unseen(), 1);
    assert_eq!(t.state_of(agy), "ended");
    assert_eq!(t.state_of(agy_t3), "idle");

    let (s, v) = t
        .patch(creator, &task_id, json!({ "status": "open" }))
        .await;
    assert_eq!(
        s.as_u16(),
        200,
        "creator stand-in must succeed once Antigravity owner ended: {v}"
    );
    assert_eq!(v["status"], "open");

    // A future paused_until also suppresses owner_left on an idle Antigravity session.
    let reset = t.state.now() + TimeDelta::hours(4);
    t.register_as(agy, "antigravity", Some(REPO), Some("main"))
        .await;
    assert_eq!(t.state_of(agy), "running");
    t.ok(
        "POST",
        &format!("/v1/agents/{}/state", agy.replace(':', "%3A")),
        Some(agy),
        Some(json!({ "state": "paused", "paused_until": reset })),
    )
    .await;
    t.exec(&format!(
        "UPDATE agents SET state = 'idle' WHERE id = '{agy}'"
    ));
    // Push last_seen back >24h while keeping paused_until in the future.
    let old_seen = (t.state.now() - TimeDelta::hours(25)).timestamp_millis();
    t.exec(&format!(
        "UPDATE agents SET last_seen = {old_seen} WHERE id = '{agy}'"
    ));
    assert!(
        !check_owner_left(agy),
        "future paused_until must suppress owner_left on idle Antigravity session"
    );
}

#[tokio::test]
async fn typed_proposal_creation_inference_and_toggling() {
    let t = T::new();
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.board("factory", &[]).await;

    // 1. Explicit `proposal: true` creates a pending proposal with no prose prefix required,
    //    forces `auto = false`, clears `ready`, and refuses `claim: true`.
    let (s, v) = t
        .call(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "title": "Add typed proposal field",
                "body": "Problem:\nNo Proposal: prefix in title or body.",
                "proposal": true,
                "auto": true,
                "claim": true,
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    let explicit_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Add typed proposal field",
                "body": "Problem:\nNo Proposal: prefix anywhere.",
                "proposal": true,
                "auto": true,
            }),
        )
        .await;
    let explicit = t.get_task(&explicit_id).await;
    assert_eq!(explicit["is_proposal"], json!(true));
    assert_eq!(explicit["proposal"], json!(true));
    assert_eq!(explicit["auto"], json!(false));
    assert_eq!(explicit["ready"], json!(false));
    assert!(explicit["ready_at"].is_null());

    // 2. Title-only `Proposal:` (case-insensitive) with `body` starting `Problem:` is inferred
    //    as a pending proposal when `proposal` is omitted.
    let title_only_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: fix watch self-restart drain race",
                "body": "Problem:\nSelf-restart races external deploy drain.",
                "auto": false,
            }),
        )
        .await;
    let title_only = t.get_task(&title_only_id).await;
    assert_eq!(title_only["is_proposal"], json!(true));
    assert_eq!(title_only["proposal"], json!(true));
    assert_eq!(title_only["auto"], json!(false));
    assert_eq!(title_only["ready"], json!(false));

    let lower_title_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "  proposal: lowercase prefix in title",
                "body": "Problem: still detected.",
            }),
        )
        .await;
    let lower_title = t.get_task(&lower_title_id).await;
    assert_eq!(lower_title["is_proposal"], json!(true));
    assert_eq!(lower_title["proposal"], json!(true));

    // 3. Malformed title near-miss is rejected when `proposal` is omitted, but allowed with
    //    explicit `proposal: true` or `proposal: false`.
    let (s, v) = t
        .call(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "title": "Proposal (found in x): near miss",
                "body": "Problem: detail",
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    assert_eq!(v["next"].as_str(), Some(board_proto::PROPOSAL_PREFIX_HINT));

    // 4. Explicit `proposal: false` overrides a `Proposal:` title so human-only tasks stay
    //    separate from pending proposals.
    let human_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: Register custom domain (user)",
                "body": "User action required.",
                "auto": false,
                "proposal": false,
            }),
        )
        .await;
    let human = t.get_task(&human_id).await;
    assert_eq!(human["is_proposal"], json!(false));
    assert_eq!(human["proposal"], json!(false));
    assert_eq!(human["auto"], json!(false));
    assert_eq!(human["ready"], json!(true));

    // 5. `GET /v1/tasks?proposal=true` lists all 3 pending proposals and excludes `human_id`.
    let listed = t
        .ok("GET", "/v1/tasks?board=factory&proposal=true", None, None)
        .await;
    let ids: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        vec![
            explicit_id.as_str(),
            title_only_id.as_str(),
            lower_title_id.as_str()
        ]
    );

    // 6. `POST /v1/tasks/{id}/claim` with `accept: true` works on a title-only proposal, and
    //    a follow-up `accept: true` reports "already accepted" because `is_proposal` persists.
    let (s, claimed) = t
        .call(
            "POST",
            &format!("/v1/tasks/{title_only_id}/claim"),
            Some(B),
            Some(json!({ "agent": B, "accept": true, "verdict": "reproduced cleanly" })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{claimed}");
    assert_eq!(claimed["auto"], json!(true));
    assert_eq!(claimed["is_proposal"], json!(true));
    assert_eq!(claimed["proposal"], json!(false));
    assert_eq!(claimed["status"], json!("doing"));

    // 7. Converting an existing open auto=true task into a proposal via PATCH `proposal: true`
    //    forces `auto = false`, clears `ready_at`, and refuses invalid combinations.
    let plain_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Convert me to proposal",
                "body": "Plain details.",
                "auto": true,
            }),
        )
        .await;
    let (s, v) = t
        .patch(A, &plain_id, json!({ "proposal": true, "auto": true }))
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );

    let (s, promoted) = t.patch(A, &plain_id, json!({ "proposal": true })).await;
    assert_eq!(s.as_u16(), 200, "{promoted}");
    assert_eq!(promoted["is_proposal"], json!(true));
    assert_eq!(promoted["proposal"], json!(true));
    assert_eq!(promoted["auto"], json!(false));
    assert_eq!(promoted["ready"], json!(false));
    assert!(promoted["ready_at"].is_null());

    // Setting `proposal: true` on a `doing` task is refused with 400 invalid_transition.
    let (s, v) = t
        .patch(B, &title_only_id, json!({ "proposal": true }))
        .await;
    assert_eq!(
        s.as_u16(),
        200,
        "already is_proposal=true is idempotent: {v}"
    );
    let doing_plain = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Active plain task",
                "auto": true,
            }),
        )
        .await;
    // Release B's doing task first so A can claim `doing_plain` into `doing`.
    assert_eq!(
        t.patch(B, &title_only_id, json!({ "status": "open" }))
            .await
            .0,
        200
    );
    assert_eq!(t.claim(A, &doing_plain).await.0, 200);
    let (s, v) = t.patch(A, &doing_plain, json!({ "proposal": true })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "{v}"
    );

    // 8. Owned blocked task converted to `proposal: true`:
    //    - emits `payload["proposal"] = true` on `task_updated` (Trail Rule),
    //    - refuses `POST /v1/tasks/{id}/done` even while owned by the caller, and
    //    - clears `ready_at` to NULL on `POST /v1/tasks/{id}/release`.
    assert_eq!(
        t.patch(
            A,
            &doing_plain,
            json!({ "status": "blocked", "blocked_reason": "needs verdict" }),
        )
        .await
        .0,
        200
    );
    let (s, blocked_prop) = t.patch(A, &doing_plain, json!({ "proposal": true })).await;
    assert_eq!(s.as_u16(), 200, "{blocked_prop}");
    assert_eq!(blocked_prop["is_proposal"], json!(true));
    assert_eq!(blocked_prop["auto"], json!(false));
    let detail = t
        .ok("GET", &format!("/v1/tasks/{doing_plain}"), None, None)
        .await;
    let last_event = detail["history"].as_array().unwrap().last().unwrap();
    assert_eq!(last_event["type"], json!("task_updated"));
    assert_eq!(last_event["payload"]["proposal"], json!(true));

    let (s, v) = t.done(A, &doing_plain, check(0)).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "owned blocked unaccepted proposal must refuse done(): {v}"
    );

    let (s, released) = t
        .call(
            "POST",
            &format!("/v1/tasks/{doing_plain}/release"),
            Some(A),
            Some(json!({ "agent": A })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{released}");
    assert_eq!(released["status"], json!("open"));
    assert_eq!(released["proposal"], json!(true));
    assert_eq!(released["ready"], json!(false));
    assert!(
        released["ready_at"].is_null(),
        "released pending proposal must have null ready_at: {released}"
    );
}

#[tokio::test]
async fn non_proposer_can_clear_proposal_on_auto_false_after_verdict_accept() {
    let t = T::new();
    const C: &str = "claude:ccc";
    t.board("factory", &[]).await;
    t.register(A, None, None).await;
    t.register(B, None, None).await;
    t.register(C, None, None).await;

    let prop_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: Register custom domain (user-owned)",
                "body": "Proposal: requires founder registrar action.",
                "priority": "p1",
                "auto": false,
            }),
        )
        .await;

    // 1. Non-proposer B cannot clear `proposal: false` without a non-proposer `verdict: accept`
    //    decision note (nor after non-accept verdict notes or a proposer self-verdict).
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop_id}/notes"),
        Some(B),
        Some(json!({ "agent": B, "kind": "decision", "text": "verdict: pending — checking" })),
    )
    .await;
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop_id}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "decision", "text": "verdict: accept — self" })),
    )
    .await;
    let (s, v) = t.patch(B, &prop_id, json!({ "proposal": false })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid_transition")),
        "self-verdict / non-accept must not satisfy acceptance gate: {v}"
    );

    // 2. Non-proposer B records a `verdict: accept` decision note.
    t.ok(
        "POST",
        &format!("/v1/tasks/{prop_id}/notes"),
        Some(B),
        Some(json!({
            "agent": B,
            "kind": "decision",
            "text": "verdict: accept — valid user-owned p1 task, keeping auto=false"
        })),
    )
    .await;

    // 3. Proposer A is STILL forbidden from clearing `proposal: false` on their own proposal.
    let (s, v) = t.patch(A, &prop_id, json!({ "proposal": false })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (403, Some("forbidden")),
        "proposer must remain forbidden even after non-proposer verdict: {v}"
    );

    // 4. Non-proposer B clears `proposal: false` while keeping `auto: false` and stripping prose.
    let (s, cleared) = t
        .patch(
            B,
            &prop_id,
            json!({
                "proposal": false,
                "body": "Requires founder registrar action.",
            }),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{cleared}");
    assert_eq!(cleared["is_proposal"], json!(false));
    assert_eq!(cleared["proposal"], json!(false));
    assert_eq!(cleared["auto"], json!(false));
    assert_eq!(cleared["ready"], json!(true));
    assert!(
        !cleared["ready_at"].is_null(),
        "clearing proposal on open unblocked auto=false task must populate ready_at: {cleared}"
    );
    let detail = t
        .ok("GET", &format!("/v1/tasks/{prop_id}"), None, None)
        .await;
    let last_event = detail["history"].as_array().unwrap().last().unwrap();
    assert_eq!(last_event["type"], json!("task_updated"));
    assert_eq!(last_event["payload"]["proposal"], json!(false));

    // Excluded from pending proposals listing (`proposal=true`).
    let listed = t
        .ok("GET", "/v1/tasks?board=factory&proposal=true", None, None)
        .await;
    assert!(
        listed
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["id"] != json!(prop_id)),
        "cleared task must not appear in proposal=true list: {listed}"
    );

    // 5. Another non-proposer C can also clear `proposal: false` on a blocked unaccepted proposal
    //    after a non-proposer `verdict: accept` decision note exists.
    let blocked_prop = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: Blocked user-owned task",
                "body": "Proposal: waiting on founder action.",
                "auto": false,
            }),
        )
        .await;
    assert_eq!(
        t.patch(
            B,
            &blocked_prop,
            json!({ "status": "blocked", "blocked_reason": "paused" })
        )
        .await
        .0
        .as_u16(),
        200
    );
    t.ok(
        "POST",
        &format!("/v1/tasks/{blocked_prop}/notes"),
        Some(B),
        Some(json!({ "agent": B, "kind": "decision", "text": "verdict: accept — valid" })),
    )
    .await;
    let (s, cleared_blocked) = t
        .patch(C, &blocked_prop, json!({ "proposal": false }))
        .await;
    assert_eq!(s.as_u16(), 200, "{cleared_blocked}");
    assert_eq!(cleared_blocked["is_proposal"], json!(false));
    assert_eq!(cleared_blocked["proposal"], json!(false));
    assert_eq!(cleared_blocked["auto"], json!(false));
    assert_eq!(cleared_blocked["status"], json!("blocked"));
    assert_eq!(cleared_blocked["ready"], json!(false));
}

#[tokio::test]
async fn claim_refused_while_managed_worker_run_is_active_and_allows_assigned_worker() {
    let t = T::new();
    t.board("factory", &[REPO]).await;
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "parallel_tasks": 4 })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    t.register(C, Some(REPO), None).await;
    let worker = "t3:managed-worker";
    t.register(worker, Some(REPO), None).await;
    let dispatch = "dispatch:mac";
    t.register(dispatch, None, None).await;

    // 1. Open auto task with an active managed worker run in `leased` (agent_id=None).
    let task_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Race-prone open task",
                "auto": true,
            }),
        )
        .await;
    let run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(dispatch),
            Some(json!({
                "board": "factory",
                "task_id": task_id,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "t3",
                "state": "leased",
            })),
        )
        .await;
    let run_id = run["id"].as_str().unwrap().to_owned();

    // Interactive agent A cannot claim while managed worker run is `leased`.
    let (s, v) = t.claim(A, &task_id).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    let msg = v["message"].as_str().unwrap();
    let next = v["next"].as_str().unwrap();
    assert!(msg.starts_with("claim refused:"), "{msg}");
    assert!(
        msg.contains(&run_id) && msg.contains("mac") && msg.contains("leased"),
        "{msg}"
    );
    assert!(
        next.contains(&run_id) && next.contains("mac") && next.contains("board run cancel"),
        "{next}"
    );
    assert_eq!(t.get_task(&task_id).await["status"], json!("open"));

    // Expected refusal: recorded in claim_refusals (Trail Rule), zero api_errors noise.
    assert_eq!(
        t.count("SELECT COUNT(*) FROM api_errors"),
        0,
        "claim_refused for active managed worker must be treated as expected error"
    );

    // 2. Transition `leased -> starting` (still agent_id=None, T3 pre-spawn window).
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run_id}"),
        None,
        Some(json!({ "state": "starting" })),
    )
    .await;
    let (s, v) = t.claim(A, &task_id).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("starting"), "{v}");

    // 3. Transition `starting -> running` with assigned worker agent_id.
    t.ok(
        "PATCH",
        &format!("/v1/runs/{run_id}"),
        None,
        Some(json!({ "state": "running", "agent_id": worker })),
    )
    .await;
    // Unrelated interactive agent A is STILL refused before `worker` claims.
    let (s, v) = t.claim(A, &task_id).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(worker), "{v}");

    // The assigned managed worker itself CAN claim the task.
    let (s, claimed) = t.claim(worker, &task_id).await;
    assert_eq!(s.as_u16(), 200, "{claimed}");
    assert_eq!(claimed["status"], json!("doing"));
    assert_eq!(claimed["owner"], json!(worker));

    // 4. `accept=true` claim path and `approved-accept(claim=true)` also refuse when an
    //    active managed worker run holds the task, leaving the proposal open and auto=false.
    let prop_id = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Proposal: Guard accept=true claim race",
                "body": "Proposal: should not accept while managed worker is active",
                "auto": false,
            }),
        )
        .await;
    let prop_run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(dispatch),
            Some(json!({
                "board": "factory",
                "task_id": prop_id,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
            })),
        )
        .await;
    let prop_run_id = prop_run["id"].as_str().unwrap().to_owned();

    let (code, err, v) = t
        .fail(
            "POST",
            &format!("/v1/tasks/{prop_id}/claim"),
            Some(B),
            Some(json!({
                "agent": B,
                "accept": true,
                "verdict": "valid proposal"
            })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert!(v["message"].as_str().unwrap().contains(&prop_run_id), "{v}");
    let prop_after = t.get_task(&prop_id).await;
    assert_eq!(prop_after["status"], json!("open"));
    assert_eq!(prop_after["auto"], json!(false));

    let created = t
        .as_user(
            "POST",
            "/v1/admin/devices",
            Some(json!({ "name": "mac-approver-race", "approver": true })),
        )
        .await;
    assert!(created.0.is_success(), "{created:?}");
    let approver_bearer = format!("Bearer {}", created.1["token"].as_str().unwrap());
    let approver_b = [
        ("authorization", approver_bearer.as_str()),
        ("x-board-agent", B),
    ];
    let (s, v) = t
        .send(
            "POST",
            &format!("/v1/tasks/{prop_id}/approved-accept"),
            &approver_b,
            Some(json!({
                "said": "accept and claim it",
                "claim": true,
            })),
        )
        .await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (409, Some("claim_refused")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains(&prop_run_id), "{v}");

    // 5. Open task with a stale owner and a leased managed worker run also refuses `take`.
    let stale_task = t
        .task_with(
            A,
            json!({
                "board": "factory",
                "title": "Stale-owned open task",
                "auto": true,
            }),
        )
        .await;
    t.state
        .db()
        .write(
            || t.state.now(),
            t.state.settings(),
            |cx| {
                cx.db.execute(
                    "UPDATE tasks SET owner = ?2 WHERE id = ?1",
                    rusqlite::params![stale_task, C],
                )?;
                Ok(())
            },
        )
        .unwrap();
    // Advance past owner_stale_after_secs (24h).
    t.advance(TimeDelta::hours(25));
    // Keep A and B fresh after clock advance.
    t.register(A, Some(REPO), None).await;
    t.register(B, Some(REPO), None).await;
    let stale_run = t
        .ok(
            "POST",
            "/v1/runs",
            Some(dispatch),
            Some(json!({
                "board": "factory",
                "task_id": stale_task,
                "kind": "worker",
                "origin": "managed",
                "device": "mac",
                "runner": "acp",
                "state": "leased",
            })),
        )
        .await;
    let stale_run_id = stale_run["id"].as_str().unwrap().to_owned();
    let (code, err, v) = t
        .fail(
            "POST",
            &format!("/v1/tasks/{stale_task}/take"),
            Some(A),
            Some(json!({ "agent": A })),
        )
        .await;
    assert_eq!((code, err.as_str()), (409, "claim_refused"), "{v}");
    assert!(
        v["message"].as_str().unwrap().contains(&stale_run_id),
        "{v}"
    );

    // 6. Once the managed worker run is cancelled, interactive claim succeeds.
    t.ok(
        "PATCH",
        &format!("/v1/runs/{stale_run_id}"),
        None,
        Some(json!({ "state": "cancelled", "reason": "yielded" })),
    )
    .await;
    let (s, claimed_after_cancel) = t.claim(A, &stale_task).await;
    assert_eq!(s.as_u16(), 200, "{claimed_after_cancel}");
    assert_eq!(claimed_after_cancel["owner"], json!(A));

    // 7. Non-worker managed runs (e.g. review) do not block task claims.
    let review_task = t.task(A, "factory", "Task with non-worker run").await;
    t.ok(
        "POST",
        "/v1/runs",
        Some(dispatch),
        Some(json!({
            "board": "factory",
            "task_id": review_task,
            "kind": "review",
            "origin": "managed",
            "device": "mac",
            "runner": "acp",
            "state": "leased",
        })),
    )
    .await;
    let (s, claimed_non_worker) = t.claim(B, &review_task).await;
    assert_eq!(s.as_u16(), 200, "{claimed_non_worker}");

    // Trail Rule: verify claim_refusals captured all refusals with exact run ids.
    let refusals: Vec<(String, String, String, String)> = t
        .state
        .db()
        .read(t.state.now(), t.state.settings(), |cx| {
            let mut stmt = cx
                .db
                .prepare("SELECT task, agent, cause, kind FROM claim_refusals ORDER BY id")?;
            let out = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(out)
        })
        .unwrap();
    assert_eq!(refusals.len(), 6, "{refusals:?}");
    assert!(refusals[0].2.contains(&run_id) && refusals[0].3 == "refused");
    assert!(refusals[1].2.contains("starting") && refusals[1].3 == "refused");
    assert!(refusals[2].2.contains(worker) && refusals[2].3 == "refused");
    assert!(refusals[3].2.contains(&prop_run_id) && refusals[3].3 == "refused");
    assert!(refusals[4].2.contains(&prop_run_id) && refusals[4].3 == "refused");
    assert!(refusals[5].2.contains(&stale_run_id) && refusals[5].3 == "take_refused");
}

#[tokio::test]
async fn non_t3_delegating_grandparent_stands_in_for_idle_child_via_parent_agent() {
    let t = T::new();
    let grandparent = "herder:gp";
    let parent = "acp:parent";
    let child = "pi:child";

    t.ok(
        "POST",
        "/v1/agents",
        Some(grandparent),
        Some(json!({
            "id": grandparent,
            "runtime": "herder",
            "device": "mac",
            "repo": REPO,
        })),
    )
    .await;
    for (id, runtime, up) in [(parent, "acp", grandparent), (child, "pi", parent)] {
        t.ok(
            "POST",
            "/v1/agents",
            Some(id),
            Some(json!({
                "id": id,
                "runtime": runtime,
                "device": "mac",
                "repo": REPO,
                "parent_agent": up,
            })),
        )
        .await;
    }

    t.board("factory", &[REPO]).await;
    let id = t.task(child, "factory", "Delegated non-T3 task").await;
    assert!(t.claim(child, &id).await.0.is_success());

    // Child goes idle -> grandparent (two hops up parent_agent) stands in with stand_in=true.
    t.ok(
        "POST",
        &format!("/v1/agents/{}/state", child.replace(':', "%3A")),
        Some(child),
        Some(json!({ "state": "idle" })),
    )
    .await;
    let (status, taken) = t
        .call(
            "POST",
            &format!("/v1/tasks/{id}/take"),
            Some(grandparent),
            Some(json!({
                "agent": grandparent,
                "reason": "standing in for idle child",
                "stand_in": true,
            })),
        )
        .await;
    assert_eq!(status.as_u16(), 200, "{taken}");
    assert_eq!(taken["owner"], grandparent);
}

#[tokio::test]
async fn sweep_once_reconciles_orphaned_secret_parked_tasks_after_server_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let t = T::over(crate::Db::open(&db_path).unwrap(), |_| {});
    t.register(A, Some(REPO), Some("main")).await;
    t.board("factory", &[REPO]).await;

    let parked_id = t.task(A, "factory", "Needs prod token").await;
    assert!(t.claim(A, &parked_id).await.0.is_success());

    // An unrelated blocked task whose prose starts similarly must never be misclassified.
    let prose_id = t.task(A, "factory", "Waiting on teammate").await;
    assert!(
        t.patch(
            A,
            &prose_id,
            json!({
                "status": "blocked",
                "blocked_reason": "waiting on secret request from Alice",
            }),
        )
        .await
        .0
        .is_success()
    );
    let prose_before = t.get_task(&prose_id).await;

    // Create a detached secret prompt that parks `parked_id` in SQLite while keeping prompt state
    // strictly in SecretBroker memory.
    let created = t
        .ok(
            "POST",
            "/v1/secrets",
            Some(A),
            Some(json!({
                "request_id": "sec-restart-1",
                "device": "mac",
                "agent": A,
                "session": "t3_alpha",
                "label": "Prod API token",
                "reason": "Authenticate deploy command",
                "prompt_ttl_secs": 600,
                "task_id": parked_id,
                "park_task_on_detach": true,
            })),
        )
        .await;
    assert_eq!(created["request_id"], "sec-restart-1");

    let detached = t
        .ok("POST", "/v1/secrets/sec-restart-1/detach", Some(A), None)
        .await;
    assert_eq!(detached["status"], "pending");
    assert_eq!(detached["parked_task"], parked_id);

    let parked_detail = t
        .ok("GET", &format!("/v1/tasks/{parked_id}"), None, None)
        .await;
    let parked_before = &parked_detail["task"];
    assert_eq!(parked_before["status"], "blocked");
    assert_eq!(
        parked_before["blocked_reason"],
        "waiting on secret request sec-restart-1 (\"Prod API token\")"
    );
    let notes_before = parked_detail["notes"].as_array().unwrap().len();
    let events_before = events_of(&t, &parked_id).await.len();

    // (a) Active in-memory prompt: sweep_once leaves the parked task completely untouched.
    t.advance(TimeDelta::seconds(30));
    crate::sweep_once(&t.state).await;
    let after_active_detail = t
        .ok("GET", &format!("/v1/tasks/{parked_id}"), None, None)
        .await;
    let after_active_sweep = &after_active_detail["task"];
    assert_eq!(after_active_sweep["status"], "blocked");
    assert_eq!(
        after_active_sweep["blocked_reason"],
        parked_before["blocked_reason"]
    );
    assert_eq!(after_active_sweep["version"], parked_before["version"]);
    assert_eq!(
        after_active_detail["notes"].as_array().unwrap().len(),
        notes_before
    );
    assert_eq!(events_of(&t, &parked_id).await.len(), events_before);

    // (b) Simulated board-server restart over the same SQLite DB: fresh empty SecretBroker.
    let restarted = t.restart(crate::Db::open(&db_path).unwrap());
    let (missing_status, _, _) = restarted
        .fail("GET", "/v1/secrets/sec-restart-1", Some(A), None)
        .await;
    assert_eq!(missing_status, 404);

    restarted.advance(TimeDelta::seconds(60));
    crate::sweep_once(&restarted.state).await;

    let reconciled_detail = restarted
        .ok("GET", &format!("/v1/tasks/{parked_id}"), None, None)
        .await;
    let reconciled = &reconciled_detail["task"];
    assert_eq!(reconciled["status"], "blocked");
    assert_eq!(
        reconciled["version"],
        parked_before["version"].as_i64().unwrap() + 1
    );
    let reason = reconciled["blocked_reason"]
        .as_str()
        .expect("reconciled blocked_reason");
    assert!(
        !reason.starts_with("waiting on secret request "),
        "reconciled reason must not re-match the waiting prefix: {reason}"
    );
    assert!(reason.contains("sec-restart-1"), "{reason}");
    assert!(reason.contains("Prod API token"), "{reason}");
    assert!(reason.contains("restart"), "{reason}");
    assert!(
        reason.contains(&format!("board update {parked_id} --status open")),
        "{reason}"
    );

    // Trail Rule Note recorded on the task.
    let notes_arr = reconciled_detail["notes"].as_array().unwrap();
    assert_eq!(notes_arr.len(), notes_before + 1, "{reconciled_detail}");
    let last_note = notes_arr.last().unwrap();
    assert_eq!(last_note["kind"], "note");
    assert_eq!(last_note["agent"], "dispatch:server");
    let note_text = last_note["text"].as_str().unwrap();
    assert!(note_text.contains("sec-restart-1"), "{note_text}");
    assert!(note_text.contains("Prod API token"), "{note_text}");
    assert!(note_text.contains("restarted"), "{note_text}");
    assert!(
        note_text.contains(&format!("board update {parked_id} --status open")),
        "{note_text}"
    );

    // Trail Rule task_updated event recorded on the event stream.
    let events_after = events_of(&restarted, &parked_id).await;
    let restart_ev = events_after
        .iter()
        .find(|(ty, payload)| ty == "task_updated" && payload["reason"] == "secret_lost_on_restart")
        .expect("secret_lost_on_restart task_updated event");
    assert_eq!(restart_ev.1["fields"], json!(["blocked_reason"]));
    assert_eq!(restart_ev.1["secret_request_id"], "sec-restart-1");
    assert_eq!(
        restart_ev.1["previous_blocked_reason"],
        parked_before["blocked_reason"]
    );
    assert_eq!(restart_ev.1["blocked_reason"], reason);

    // Unrelated prose-blocked task stayed untouched.
    let prose_after = restarted.get_task(&prose_id).await;
    assert_eq!(
        prose_after["blocked_reason"],
        prose_before["blocked_reason"]
    );
    assert_eq!(prose_after["version"], prose_before["version"]);

    // (c) Idempotency: repeat sweeps emit no further version bumps, notes, or events.
    let version_after_reconcile = reconciled["version"].clone();
    let note_count_after_reconcile = notes_arr.len();
    let event_count_after_reconcile = events_after.len();
    restarted.advance(TimeDelta::seconds(60));
    crate::sweep_once(&restarted.state).await;
    restarted.advance(TimeDelta::seconds(60));
    crate::sweep_once(&restarted.state).await;

    let after_repeat_detail = restarted
        .ok("GET", &format!("/v1/tasks/{parked_id}"), None, None)
        .await;
    let after_repeat = &after_repeat_detail["task"];
    assert_eq!(after_repeat["status"], "blocked");
    assert_eq!(after_repeat["version"], version_after_reconcile);
    assert_eq!(after_repeat["blocked_reason"], reason);
    assert_eq!(
        after_repeat_detail["notes"].as_array().unwrap().len(),
        note_count_after_reconcile
    );
    assert_eq!(
        events_of(&restarted, &parked_id).await.len(),
        event_count_after_reconcile
    );

    // Reopening via PATCH status=open clears blocked_reason and makes the task ready again.
    let (reopen_status, reopened) = restarted
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{parked_id}"),
            Some(json!({ "status": "open", "version": version_after_reconcile })),
        )
        .await;
    assert!(reopen_status.is_success(), "{reopened}");
    assert_eq!(reopened["status"], "open");
    assert_eq!(reopened["blocked_reason"], Value::Null);
    assert_eq!(reopened["ready"], true);
}

#[tokio::test]
async fn saved_secret_with_open_ask_or_undone_blocker_updates_blocked_reason_without_restart_false_positive()
 {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let t = T::over(crate::Db::open(&db_path).unwrap(), |_| {});
    t.register(A, Some(REPO), Some("main")).await;
    t.register(B, Some(REPO), Some("main")).await;
    t.register(C, Some(REPO), Some("main")).await;
    t.board("factory", &[REPO]).await;

    let dep_id = t.task(A, "factory", "Undone prerequisite").await;

    // Case A: Saved secret while an open ask holds the task -> blocked_reason moves from the
    // stale secret wait prefix to `waiting on ask #<id>` with a Trail Rule task_updated event.
    let ask_task = t.task(A, "factory", "Needs secret and user decision").await;
    assert!(t.claim(A, &ask_task).await.0.is_success());
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A,
                "board": "factory",
                "task": ask_task,
                "kind": "decision",
                "question": "Pick target environment?",
                "options": ["staging", "prod"],
            })),
        )
        .await;
    let ask_id = ask["id"].as_i64().unwrap();

    t.ok(
        "POST",
        "/v1/secrets",
        Some(A),
        Some(json!({
            "request_id": "sec-saved-ask",
            "device": "mac",
            "agent": A,
            "session": "t3_saved_ask",
            "label": "Deploy token",
            "reason": "Authenticate deploy",
            "prompt_ttl_secs": 600,
            "task_id": ask_task,
            "park_task_on_detach": true,
        })),
    )
    .await;
    let det_ask = t
        .ok("POST", "/v1/secrets/sec-saved-ask/detach", Some(A), None)
        .await;
    assert_eq!(det_ask["parked_task"], ask_task);
    let ask_parked = t.get_task(&ask_task).await;
    assert_eq!(
        ask_parked["blocked_reason"],
        "waiting on secret request sec-saved-ask (\"Deploy token\")"
    );

    let saved_ask = t
        .ok(
            "POST",
            "/v1/secrets/sec-saved-ask/cancel",
            Some(A),
            Some(json!({ "answered_locally": true })),
        )
        .await;
    assert_eq!(saved_ask["status"], "saved");

    let ask_after_detail = t
        .ok("GET", &format!("/v1/tasks/{ask_task}"), None, None)
        .await;
    let ask_after = &ask_after_detail["task"];
    assert_eq!(ask_after["status"], "blocked");
    assert_eq!(
        ask_after["version"],
        ask_parked["version"].as_i64().unwrap() + 1
    );
    let expected_ask_reason = format!("waiting on ask #{ask_id}");
    assert_eq!(ask_after["blocked_reason"], expected_ask_reason);
    assert!(
        ask_after_detail["notes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| {
                let text = n["text"].as_str().unwrap_or("");
                text.contains("sec-saved-ask") && text.contains("answered locally")
            }),
        "expected answered secret note: {ask_after_detail}"
    );
    let ask_events = events_of(&t, &ask_task).await;
    let ask_ev = ask_events
        .iter()
        .find(|(ty, p)| ty == "task_updated" && p["reason"] == "secret_answered_still_blocked")
        .expect("secret_answered_still_blocked event on ask_task");
    assert_eq!(ask_ev.1["fields"], json!(["blocked_reason"]));
    assert_eq!(ask_ev.1["blocked_reason"], expected_ask_reason);
    assert_eq!(
        ask_ev.1["previous_blocked_reason"],
        ask_parked["blocked_reason"]
    );
    assert_eq!(ask_ev.1["secret_request_id"], "sec-saved-ask");
    assert_eq!(ask_ev.1["open_ask"], ask_id);

    // Subsequent metadata PATCH on the still-blocked task remains valid.
    let (patch_status, patched_ask) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{ask_task}"),
            Some(json!({ "priority": "p1", "version": ask_after["version"] })),
        )
        .await;
    assert!(patch_status.is_success(), "{patched_ask}");
    assert_eq!(patched_ask["blocked_reason"], expected_ask_reason);

    // Case B: Saved secret while an undone blocker holds the task (no open ask) ->
    // blocked_reason is cleared to null since the undone blocker justifies status=blocked.
    let blocker_task = t.task(B, "factory", "Needs secret and prerequisite").await;
    assert!(t.claim(B, &blocker_task).await.0.is_success());
    let (add_blk_status, with_blk) = t
        .patch(B, &blocker_task, json!({ "blockers": [dep_id] }))
        .await;
    assert!(add_blk_status.is_success(), "{with_blk}");

    t.ok(
        "POST",
        "/v1/secrets",
        Some(B),
        Some(json!({
            "request_id": "sec-saved-blocker",
            "device": "mac",
            "agent": B,
            "session": "t3_saved_blocker",
            "label": "DB password",
            "reason": "Run migration",
            "prompt_ttl_secs": 600,
            "task_id": blocker_task,
            "park_task_on_detach": true,
        })),
    )
    .await;
    let det_blk = t
        .ok(
            "POST",
            "/v1/secrets/sec-saved-blocker/detach",
            Some(B),
            None,
        )
        .await;
    assert_eq!(det_blk["parked_task"], blocker_task);
    let blk_parked = t.get_task(&blocker_task).await;
    assert_eq!(
        blk_parked["blocked_reason"],
        "waiting on secret request sec-saved-blocker (\"DB password\")"
    );

    let saved_blk = t
        .ok(
            "POST",
            "/v1/secrets/sec-saved-blocker/cancel",
            Some(B),
            Some(json!({ "answered_locally": true })),
        )
        .await;
    assert_eq!(saved_blk["status"], "saved");

    let blk_after_detail = t
        .ok("GET", &format!("/v1/tasks/{blocker_task}"), None, None)
        .await;
    let blk_after = &blk_after_detail["task"];
    assert_eq!(blk_after["status"], "blocked");
    assert_eq!(
        blk_after["version"],
        blk_parked["version"].as_i64().unwrap() + 1
    );
    assert_eq!(blk_after["blocked_reason"], Value::Null);
    let blk_events = events_of(&t, &blocker_task).await;
    let blk_ev = blk_events
        .iter()
        .find(|(ty, p)| ty == "task_updated" && p["reason"] == "secret_answered_still_blocked")
        .expect("secret_answered_still_blocked event on blocker_task");
    assert_eq!(blk_ev.1["fields"], json!(["blocked_reason"]));
    assert_eq!(blk_ev.1["blocked_reason"], Value::Null);
    assert_eq!(
        blk_ev.1["previous_blocked_reason"],
        blk_parked["blocked_reason"]
    );
    assert_eq!(blk_ev.1["secret_request_id"], "sec-saved-blocker");
    assert_eq!(
        blk_ev.1["undone_blockers"],
        json!([format!("{dep_id} (open)")])
    );

    // Subsequent metadata PATCH on the blocker-held task remains valid with null blocked_reason.
    let (patch_blk_status, patched_blk) = t
        .as_user(
            "PATCH",
            &format!("/v1/tasks/{blocker_task}"),
            Some(json!({ "priority": "p1", "version": blk_after["version"] })),
        )
        .await;
    assert!(patch_blk_status.is_success(), "{patched_blk}");
    assert_eq!(patched_blk["blocked_reason"], Value::Null);

    // Case C: Both an open ask and an undone blocker hold the task -> blocked_reason names the
    // open ask and the Trail Rule event records both open_ask and undone_blockers.
    let both_task = t.task(C, "factory", "Needs secret, ask, and blocker").await;
    assert!(t.claim(C, &both_task).await.0.is_success());
    assert!(
        t.patch(C, &both_task, json!({ "blockers": [dep_id] }))
            .await
            .0
            .is_success()
    );
    let both_ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(C),
            Some(json!({
                "agent": C,
                "board": "factory",
                "task": both_task,
                "kind": "decision",
                "question": "Proceed after prerequisite?",
                "options": ["yes", "no"],
            })),
        )
        .await;
    let both_ask_id = both_ask["id"].as_i64().unwrap();
    t.ok(
        "POST",
        "/v1/secrets",
        Some(C),
        Some(json!({
            "request_id": "sec-saved-both",
            "device": "mac",
            "agent": C,
            "session": "t3_saved_both",
            "label": "API key",
            "reason": "Call upstream",
            "prompt_ttl_secs": 600,
            "task_id": both_task,
            "park_task_on_detach": true,
        })),
    )
    .await;
    t.ok("POST", "/v1/secrets/sec-saved-both/detach", Some(C), None)
        .await;
    let saved_both = t
        .ok(
            "POST",
            "/v1/secrets/sec-saved-both/cancel",
            Some(C),
            Some(json!({ "answered_locally": true })),
        )
        .await;
    assert_eq!(saved_both["status"], "saved");
    let both_after = t.get_task(&both_task).await;
    let expected_both_reason = format!("waiting on ask #{both_ask_id}");
    assert_eq!(both_after["status"], "blocked");
    assert_eq!(both_after["blocked_reason"], expected_both_reason);
    let both_events = events_of(&t, &both_task).await;
    let both_ev = both_events
        .iter()
        .find(|(ty, p)| ty == "task_updated" && p["reason"] == "secret_answered_still_blocked")
        .expect("secret_answered_still_blocked event on both_task");
    assert_eq!(both_ev.1["open_ask"], both_ask_id);
    assert_eq!(
        both_ev.1["undone_blockers"],
        json!([format!("{dep_id} (open)")])
    );

    let snap_versions = [
        (
            ask_task.clone(),
            patched_ask["version"].clone(),
            json!(expected_ask_reason),
        ),
        (
            blocker_task.clone(),
            patched_blk["version"].clone(),
            Value::Null,
        ),
        (
            both_task.clone(),
            both_after["version"].clone(),
            json!(expected_both_reason),
        ),
    ];
    let snap_counts: Vec<(usize, usize)> = {
        let mut out = Vec::new();
        for (tid, _, _) in &snap_versions {
            let d = t.ok("GET", &format!("/v1/tasks/{tid}"), None, None).await;
            let n = d["notes"].as_array().unwrap().len();
            let e = events_of(&t, tid).await.len();
            out.push((n, e));
        }
        out
    };

    // Advance past SecretBroker TOMBSTONE_KEEP_SECS (300s) so all three tombstones are evicted,
    // then run sweep_once: none of the tasks may be flagged as secret_lost_on_restart.
    t.advance(TimeDelta::seconds(360));
    for req_id in ["sec-saved-ask", "sec-saved-blocker", "sec-saved-both"] {
        let (code, _, _) = t
            .fail("GET", &format!("/v1/secrets/{req_id}"), Some(A), None)
            .await;
        assert_eq!(code, 404, "tombstone for {req_id} should be evicted");
    }
    crate::sweep_once(&t.state).await;

    for ((tid, expected_ver, expected_reason), (expected_notes, expected_events)) in
        snap_versions.iter().zip(&snap_counts)
    {
        let d = t.ok("GET", &format!("/v1/tasks/{tid}"), None, None).await;
        assert_eq!(d["task"]["status"], "blocked", "{tid}");
        assert_eq!(d["task"]["version"], *expected_ver, "{tid}");
        assert_eq!(d["task"]["blocked_reason"], *expected_reason, "{tid}");
        assert_eq!(
            d["notes"].as_array().unwrap().len(),
            *expected_notes,
            "{tid}"
        );
        let evs = events_of(&t, tid).await;
        assert_eq!(evs.len(), *expected_events, "{tid}");
        assert!(
            !evs.iter()
                .any(|(ty, p)| ty == "task_updated" && p["reason"] == "secret_lost_on_restart"),
            "unexpected secret_lost_on_restart after tombstone expiry for {tid}: {evs:?}"
        );
    }

    // Simulated board-server restart over the same SQLite DB + sweep_once must likewise emit
    // no secret_lost_on_restart event or mutation.
    let restarted = t.restart(crate::Db::open(&db_path).unwrap());
    restarted.advance(TimeDelta::seconds(60));
    crate::sweep_once(&restarted.state).await;

    for ((tid, expected_ver, expected_reason), (expected_notes, expected_events)) in
        snap_versions.iter().zip(&snap_counts)
    {
        let d = restarted
            .ok("GET", &format!("/v1/tasks/{tid}"), None, None)
            .await;
        assert_eq!(d["task"]["status"], "blocked", "{tid}");
        assert_eq!(d["task"]["version"], *expected_ver, "{tid}");
        assert_eq!(d["task"]["blocked_reason"], *expected_reason, "{tid}");
        assert_eq!(
            d["notes"].as_array().unwrap().len(),
            *expected_notes,
            "{tid}"
        );
        let evs = events_of(&restarted, tid).await;
        assert_eq!(evs.len(), *expected_events, "{tid}");
        assert!(
            !evs.iter()
                .any(|(ty, p)| ty == "task_updated" && p["reason"] == "secret_lost_on_restart"),
            "unexpected secret_lost_on_restart after server restart for {tid}: {evs:?}"
        );
    }
}

#[tokio::test]
async fn cancel_secret_bounds_and_validates_optional_json_body() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt as _;

    let t = T::new();
    let create = |req_id: &str| {
        json!({
            "request_id": req_id,
            "device": "mac",
            "agent": A,
            "session": "sess-cancel-bounds",
            "label": "Deploy token",
            "reason": "Need token for deploy",
            "fields": [{ "name": "value", "label": "Token", "optional": false }],
            "ttl_secs": 300,
            "prompt_ttl_secs": 300,
            "notify_telegram_after_secs": 60
        })
    };

    // 1. Empty body cancels cleanly with defaults (`answered_locally = false`).
    t.ok("POST", "/v1/secrets", Some(A), Some(create("sec-empty")))
        .await;
    let empty_cancelled = t
        .ok("POST", "/v1/secrets/sec-empty/cancel", Some(A), None)
        .await;
    assert_eq!(empty_cancelled["status"], "cancelled");

    // 2. Valid JSON body parses `answered_locally: true`.
    t.ok("POST", "/v1/secrets", Some(A), Some(create("sec-valid")))
        .await;
    let valid_cancelled = t
        .ok(
            "POST",
            "/v1/secrets/sec-valid/cancel",
            Some(A),
            Some(json!({ "answered_locally": true, "reason": "answered on mac" })),
        )
        .await;
    assert_eq!(valid_cancelled["status"], "saved");

    // 3. Malformed JSON returns 400 `invalid` with an actionable `next` hint.
    t.ok("POST", "/v1/secrets", Some(A), Some(create("sec-bad")))
        .await;
    let bearer = format!("Bearer {}", t.token);
    let bad_req = Request::builder()
        .method("POST")
        .uri("/v1/secrets/sec-bad/cancel")
        .header("authorization", &bearer)
        .header("x-board-agent", A)
        .header("content-type", "application/json")
        .body(Body::from("{not valid json"))
        .unwrap();
    let bad_resp = t.app.clone().oneshot(bad_req).await.unwrap();
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
    let bad_bytes = axum::body::to_bytes(bad_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let bad_json: Value = serde_json::from_slice(&bad_bytes).unwrap();
    assert_eq!(bad_json["code"], "invalid");
    assert!(bad_json["next"].is_string());

    // 4. Oversized body (> 16 KiB) is rejected with 400 `invalid` before deserialization.
    let big_reason = "x".repeat(20 * 1024);
    let (code, err_code, body) = t
        .fail(
            "POST",
            "/v1/secrets/sec-bad/cancel",
            Some(A),
            Some(json!({ "reason": big_reason })),
        )
        .await;
    assert_eq!(code, 400);
    assert_eq!(err_code, "invalid");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|m| m.contains("exceeds")),
        "expected size-limit error message, got {body}"
    );
}

#[tokio::test]
async fn task_create_and_update_canonicalize_bare_owner_repo() {
    let t = setup().await;
    t.board("gh", &["github.com/acme/app"]).await;
    t.board("gl", &["gitlab.com/acme/app"]).await;
    t.board("local-host", &["local/masters"]).await;

    // 1. Bare owner/repo on a GitHub board normalizes to github.com/<owner>/<repo>.
    let created = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "gh",
                "agent": A,
                "title": "Bare owner/repo on GitHub board",
                "repo": "Acme/App.git",
            })),
        )
        .await;
    assert_eq!(created["repo"], "github.com/acme/app");

    // 2. Bare owner/repo not listed on the board defaults to github.com/<owner>/<repo>.
    let external = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "gh",
                "agent": A,
                "title": "Bare external owner/repo",
                "repo": "other-org/other-repo",
            })),
        )
        .await;
    let ext_id = external["id"].as_str().unwrap().to_owned();
    assert_eq!(external["repo"], "github.com/other-org/other-repo");

    // 3. PATCH /v1/tasks/{id} canonicalizes bare owner/repo against board.repos.
    let updated = t
        .ok(
            "PATCH",
            &format!("/v1/tasks/{ext_id}"),
            Some(A),
            Some(json!({
                "agent": A,
                "version": external["version"],
                "repo": "acme/app",
            })),
        )
        .await;
    assert_eq!(updated["repo"], "github.com/acme/app");

    // 4. Explicit scheme URLs keep their explicit host instead of prepending github.com/.
    let explicit_scheme = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "gh",
                "agent": A,
                "title": "Explicit single-label host URL",
                "repo": "https://local/masters",
            })),
        )
        .await;
    assert_eq!(explicit_scheme["repo"], "local/masters");

    // 5. Bare owner/repo on a non-GitHub board resolves to that board's host.
    let gl_created = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "gl",
                "agent": A,
                "title": "Bare owner/repo on GitLab board",
                "repo": "acme/app",
            })),
        )
        .await;
    let gl_id = gl_created["id"].as_str().unwrap().to_owned();
    assert_eq!(gl_created["repo"], "gitlab.com/acme/app");

    let gl_cleared = t
        .ok(
            "PATCH",
            &format!("/v1/tasks/{gl_id}"),
            Some(A),
            Some(json!({ "agent": A, "version": gl_created["version"], "repo": null })),
        )
        .await;
    assert!(gl_cleared["repo"].is_null());

    let gl_updated = t
        .ok(
            "PATCH",
            &format!("/v1/tasks/{gl_id}"),
            Some(A),
            Some(json!({ "agent": A, "version": gl_cleared["version"], "repo": "Acme/App" })),
        )
        .await;
    assert_eq!(gl_updated["repo"], "gitlab.com/acme/app");

    // 6. Exact board 2-segment key (local/masters) stays untouched.
    let local_host_task = t
        .ok(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "local-host",
                "agent": A,
                "title": "Exact 2-segment board repo",
                "repo": "local/masters",
            })),
        )
        .await;
    assert_eq!(local_host_task["repo"], "local/masters");

    // 7. Bare owner/repo whose canonical form exceeds REPO_KEY_MAX is rejected with 400 invalid.
    let too_long = format!(
        "acme/{}",
        "a".repeat(board_proto::REPO_KEY_MAX - "acme/".len() - 2)
    );
    let (code, err_code, _) = t
        .fail(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({
                "board": "gh",
                "agent": A,
                "title": "Oversized bare repo",
                "repo": too_long,
            })),
        )
        .await;
    assert_eq!((code, err_code.as_str()), (400, "invalid"));
}

#[tokio::test]
async fn list_tasks_refuses_unknown_board_with_same_not_found_as_create_task() {
    let t = setup().await;

    let (create_status, create_err) = t
        .call(
            "POST",
            "/v1/tasks",
            Some(A),
            Some(json!({ "board": "nosuch", "agent": A, "title": "Check missing board" })),
        )
        .await;
    assert_eq!(create_status.as_u16(), 404, "{create_err}");
    assert_eq!(create_err["code"], "not_found");
    assert_eq!(create_err["message"], "board nosuch does not exist");
    assert!(
        create_err["next"]
            .as_str()
            .unwrap()
            .contains("GET /v1/boards"),
        "{create_err}"
    );

    // Plain list, search (`q=`), and `live=true` on an unknown board all return the exact
    // same `not_found` error as `POST /v1/tasks`.
    for path in [
        "/v1/tasks?board=nosuch",
        "/v1/tasks?board=nosuch&q=x",
        "/v1/tasks?board=nosuch&closed=false",
        "/v1/tasks?board=nosuch&live=true",
    ] {
        let (status, err) = t.call("GET", path, None, None).await;
        assert_eq!(status, create_status, "{path}: {err}");
        assert_eq!(err, create_err, "{path}");
    }

    // An existing empty board still succeeds with an empty list.
    let empty = t.ok("GET", "/v1/tasks?board=factory", None, None).await;
    assert_eq!(empty, json!([]));
}

#[tokio::test]
async fn task_update_sets_clears_preserves_and_refuses_invalid_parent() {
    let t = setup().await;
    t.board("other", &[]).await;
    let root = t.task(A, "factory", "Root epic").await;
    let child = t.task(A, "factory", "Child task").await;
    let grandchild = t.task(A, "factory", "Grandchild task").await;
    let other_parent = t.task(A, "factory", "Second epic").await;
    let elsewhere = t.task(A, "other", "Other board task").await;

    // Set parent on child -> root, verify task.parent, parent filter list, and history event.
    let (s, updated) = t.patch(A, &child, json!({ "parent": root })).await;
    assert!(s.is_success(), "{updated}");
    assert_eq!(updated["parent"], root);
    let children = t
        .ok("GET", &format!("/v1/tasks?parent={root}"), None, None)
        .await;
    assert_eq!(
        children
            .as_array()
            .unwrap()
            .iter()
            .map(|task| task["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![child.as_str()]
    );
    let detail = t.ok("GET", &format!("/v1/tasks/{child}"), None, None).await;
    let last_event = detail["history"].as_array().unwrap().last().unwrap();
    assert_eq!(last_event["type"], "task_updated");
    assert_eq!(last_event["payload"]["fields"], json!(["parent"]));
    assert_eq!(last_event["payload"]["parent"], json!(root));
    assert_eq!(last_event["payload"]["previous_parent"], json!(null));

    // Omitting `parent` leaves it unchanged and does not record "parent" in history.
    let version_before_title = updated["version"].as_i64().unwrap();
    let (s, renamed) = t
        .patch(A, &child, json!({ "title": "Child task renamed" }))
        .await;
    assert!(s.is_success(), "{renamed}");
    assert_eq!(renamed["parent"], root);
    assert_eq!(
        renamed["version"].as_i64().unwrap(),
        version_before_title + 1
    );
    let detail = t.ok("GET", &format!("/v1/tasks/{child}"), None, None).await;
    let last_event = detail["history"].as_array().unwrap().last().unwrap();
    assert_eq!(last_event["payload"]["fields"], json!(["title"]));
    assert!(last_event["payload"].get("parent").is_none());

    // Setting the same parent again is a no-op (version unchanged).
    let version_before_noop = renamed["version"].as_i64().unwrap();
    let (s, noop) = t.patch(A, &child, json!({ "parent": root })).await;
    assert!(s.is_success(), "{noop}");
    assert_eq!(noop["version"].as_i64().unwrap(), version_before_noop);

    // Build a 3-level chain: root -> child -> grandchild.
    let (s, gc) = t.patch(A, &grandchild, json!({ "parent": child })).await;
    assert!(s.is_success(), "{gc}");
    assert_eq!(gc["parent"], child);

    // Refusal 1: cross-board parent.
    let (s, v) = t.patch(A, &child, json!({ "parent": elsewhere })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    let next = v["next"].as_str().unwrap();
    assert!(
        next.contains(&format!(
            "parent {elsewhere} belongs to board other, not factory"
        )) && next.contains("blockers"),
        "{v}"
    );

    // Refusal 2: task as its own parent.
    let (s, v) = t.patch(A, &child, json!({ "parent": child })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("own parent")
            && v["next"].as_str().unwrap().contains("--parent none"),
        "{v}"
    );

    // Refusal 3: direct child as parent (2-node cycle).
    let (s, v) = t.patch(A, &root, json!({ "parent": child })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("cycle")
            && v["next"].as_str().unwrap().contains("subtree"),
        "{v}"
    );

    // Refusal 4: deeper descendant as parent (3-node cycle).
    let (s, v) = t.patch(A, &root, json!({ "parent": grandchild })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("descendant")
            && v["next"].as_str().unwrap().contains("subtree"),
        "{v}"
    );

    // Refusal 5: non-existent parent.
    let (s, v) = t.patch(A, &child, json!({ "parent": "factory-999" })).await;
    assert_eq!(
        (s.as_u16(), v["code"].as_str()),
        (400, Some("invalid")),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("does not exist")
            && !v["next"].as_str().unwrap().is_empty(),
        "{v}"
    );

    // Another agent (B, non-creator) may also reparent and clear parent (same edit permissions).
    let (s, moved) = t.patch(B, &child, json!({ "parent": other_parent })).await;
    assert!(s.is_success(), "{moved}");
    assert_eq!(moved["parent"], other_parent);
    let detail = t.ok("GET", &format!("/v1/tasks/{child}"), None, None).await;
    let last_event = detail["history"].as_array().unwrap().last().unwrap();
    assert_eq!(last_event["payload"]["fields"], json!(["parent"]));
    assert_eq!(last_event["payload"]["parent"], json!(other_parent));
    assert_eq!(last_event["payload"]["previous_parent"], json!(root));

    let root_children = t
        .ok("GET", &format!("/v1/tasks?parent={root}"), None, None)
        .await;
    assert_eq!(root_children, json!([]));
    let other_children = t
        .ok(
            "GET",
            &format!("/v1/tasks?parent={other_parent}"),
            None,
            None,
        )
        .await;
    assert_eq!(other_children.as_array().unwrap().len(), 1);
    assert_eq!(other_children[0]["id"], child);

    // Clear parent with `parent: null` and verify list + history.
    let (s, cleared) = t.patch(B, &child, json!({ "parent": null })).await;
    assert!(s.is_success(), "{cleared}");
    assert!(cleared.get("parent").is_none() || cleared["parent"].is_null());
    let other_children = t
        .ok(
            "GET",
            &format!("/v1/tasks?parent={other_parent}"),
            None,
            None,
        )
        .await;
    assert_eq!(other_children, json!([]));
    let detail = t.ok("GET", &format!("/v1/tasks/{child}"), None, None).await;
    let last_event = detail["history"].as_array().unwrap().last().unwrap();
    assert_eq!(last_event["type"], "task_updated");
    assert_eq!(last_event["payload"]["fields"], json!(["parent"]));
    assert_eq!(last_event["payload"]["parent"], json!(null));
    assert_eq!(
        last_event["payload"]["previous_parent"],
        json!(other_parent)
    );
}

#[tokio::test]
async fn take_of_stale_review_task_with_undone_blocker_keeps_it_in_review_and_reports_why() {
    let t = setup().await;
    t.register(B, Some(REPO), Some("main")).await;

    let blocker = t.task(A, "factory", "Open blocker").await;
    let id = t.task(A, "factory", "Review task with blocker").await;
    assert!(t.claim(A, &id).await.0.is_success());
    let (s, parked) = t
        .patch(A, &id, json!({ "status": "review", "blockers": [blocker] }))
        .await;
    assert!(s.is_success(), "{parked}");

    // Even when B already holds a task in `doing` (filling max_doing_per_agent and
    // parallel_tasks=1), taking a waiting review task succeeds without entering `doing`.
    let b_doing = t.task(B, "factory", "B's active doing task").await;
    assert!(t.claim(B, &b_doing).await.0.is_success());

    // Advance past stale_after while keeping B live by touching B after advancing.
    t.advance(stale_after() + TimeDelta::minutes(1));
    assert_eq!(t.get_task(&id).await["owner_stale"], true);

    let (s, taken) = take(&t, B, &id).await;
    assert_eq!(
        (s, taken["owner"].as_str(), taken["status"].as_str()),
        (200, Some(B), Some("review")),
        "{taken}"
    );
    assert_eq!(taken["owner_stale"], false);
    let reason = taken["claim_held"]
        .as_str()
        .expect("take reply must explain why the review task stayed in review");
    assert!(
        reason.contains(&id)
            && reason.contains(&format!("{blocker} (open)"))
            && reason.contains("stayed in review"),
        "{reason}"
    );

    // Subsequent GET omits transient `claim_held`, keeps status=review under B, and preserves
    // the Trail Rule record on the `task_taken` event.
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    assert_eq!(detail["task"]["status"], "review");
    assert_eq!(detail["task"]["owner"], B);
    assert!(detail["task"].get("claim_held").is_none(), "{detail}");
    let taken_event = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_taken")
        .expect("task_taken event must be recorded");
    assert_eq!(taken_event["actor"], B);
    assert_eq!(taken_event["payload"]["from"], A);
    assert_eq!(taken_event["payload"]["status"], "review");
    assert_eq!(taken_event["payload"]["claim_held"], reason);

    // Release B's doing task so B has a free slot.
    t.ok(
        "POST",
        &format!("/v1/tasks/{b_doing}/release"),
        Some(B),
        Some(json!({ "agent": B })),
    )
    .await;

    // ALONGSIDE_RULE: a blocker in `review` owned by the taker does not hold the task, so
    // taking another stale review task blocked only on B's review blocker moves it to `doing`.
    assert!(t.claim(B, &blocker).await.0.is_success());
    let (s, v) = t.patch(B, &blocker, json!({ "status": "review" })).await;
    assert!(s.is_success(), "{v}");

    let alongside_id = t
        .task(A, "factory", "Review task alongside B's blocker")
        .await;
    assert!(t.claim(A, &alongside_id).await.0.is_success());
    let (s, v) = t
        .patch(
            A,
            &alongside_id,
            json!({ "status": "review", "blockers": [blocker] }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    t.advance(stale_after() + TimeDelta::minutes(1));
    let (s, moved) = take(&t, B, &alongside_id).await;
    assert_eq!(
        (s, moved["owner"].as_str(), moved["status"].as_str()),
        (200, Some(B), Some("doing")),
        "{moved}"
    );
    assert!(moved.get("claim_held").is_none(), "{moved}");
}

#[tokio::test]
async fn take_of_stale_review_task_with_future_not_before_keeps_it_in_review_and_reports_why() {
    let t = setup().await;
    t.set_parallel_tasks("factory", 2).await;
    t.register(B, Some(REPO), Some("main")).await;

    let not_before = t.state.now() + stale_after() + TimeDelta::hours(4);
    let formatted_nb = not_before.format("%Y-%m-%d %H:%MZ").to_string();

    // 1. Future `not_before` alone keeps the taken review task in `review` and reports why.
    let id = t.task(A, "factory", "Review task waiting on date").await;
    assert!(t.claim(A, &id).await.0.is_success());
    let (s, parked) = t
        .patch(
            A,
            &id,
            json!({ "status": "review", "not_before": not_before.to_rfc3339() }),
        )
        .await;
    assert!(s.is_success(), "{parked}");

    // 2. Both an undone blocker and a future `not_before` name both waits in `claim_held`.
    let blocker = t.task(A, "factory", "Another open blocker").await;
    let both_id = t
        .task(A, "factory", "Review task with blocker and date")
        .await;
    assert!(t.claim(A, &both_id).await.0.is_success());
    let (s, parked_both) = t
        .patch(
            A,
            &both_id,
            json!({
                "status": "review",
                "blockers": [blocker],
                "not_before": not_before.to_rfc3339()
            }),
        )
        .await;
    assert!(s.is_success(), "{parked_both}");

    t.advance(stale_after() + TimeDelta::minutes(1));
    assert_eq!(t.get_task(&id).await["owner_stale"], true);
    assert_eq!(t.get_task(&both_id).await["owner_stale"], true);

    let (s, taken) = take(&t, B, &id).await;
    assert_eq!(
        (s, taken["owner"].as_str(), taken["status"].as_str()),
        (200, Some(B), Some("review")),
        "{taken}"
    );
    assert_eq!(taken["owner_stale"], false);
    let reason = taken["claim_held"]
        .as_str()
        .expect("take reply must explain the not_before hold");
    assert!(
        reason.contains(&id)
            && reason.contains(&format!("until {formatted_nb}"))
            && reason.contains("stayed in review"),
        "{reason}"
    );
    let detail = t.ok("GET", &format!("/v1/tasks/{id}"), None, None).await;
    let taken_event = detail["history"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|e| e["type"] == "task_taken")
        .expect("task_taken event must be recorded");
    assert_eq!(taken_event["payload"]["status"], "review");
    assert_eq!(taken_event["payload"]["claim_held"], reason);

    let (s, taken_both) = take(&t, B, &both_id).await;
    assert_eq!(
        (
            s,
            taken_both["owner"].as_str(),
            taken_both["status"].as_str()
        ),
        (200, Some(B), Some("review")),
        "{taken_both}"
    );
    let both_reason = taken_both["claim_held"]
        .as_str()
        .expect("take reply must explain both waits");
    assert!(
        both_reason.contains(&format!("{blocker} (open)"))
            && both_reason.contains(&format!("until {formatted_nb}"))
            && both_reason.contains("stayed in review"),
        "{both_reason}"
    );

    // 3. Once `not_before` has passed, taking a stale review task moves it into `doing`.
    t.advance(TimeDelta::hours(4) + stale_after() + TimeDelta::minutes(1));
    assert_eq!(t.get_task(&id).await["owner_stale"], true);
    let (s, resumed) = take(&t, A, &id).await;
    assert_eq!(
        (s, resumed["owner"].as_str(), resumed["status"].as_str()),
        (200, Some(A), Some("doing")),
        "{resumed}"
    );
    assert!(resumed.get("claim_held").is_none(), "{resumed}");
}
