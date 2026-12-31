use board::brief::{WORKER_BRIEF_CHARS_MAX, WORKER_CLOSER, worker_brief};
use board_proto::{BoardSlug, TaskId};

fn flat(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn worker_brief_clarifies_pr_merge_ownership_under_and_off_autopilot() {
    let slug: BoardSlug = "factory".parse().unwrap();
    let task = TaskId::new(&slug, 1000);
    let brief = worker_brief(&slug, &task, WORKER_CLOSER);
    let chars = brief.chars().count();
    assert!(
        chars < WORKER_BRIEF_CHARS_MAX,
        "default worker brief has {chars} characters (limit {WORKER_BRIEF_CHARS_MAX})"
    );
    let worker = flat(&brief);
    for rule in [
        "Do not turn on auto-merge and do not merge it:",
        "under autopilot, the review judge decides and the dispatcher merges once checks pass (do not tell the user to merge it);",
        "when autopilot is off, the PR waits for the user.",
    ] {
        assert!(worker.contains(rule), "missing {rule:?} in {worker}");
    }
}
