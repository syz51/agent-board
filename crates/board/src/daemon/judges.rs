//! The dispatcher's judges, merges and finishes on a daemon-dispatch board
//! (`docs/DESIGN.md`, "Daemon dispatch", Judges, Merging and finishing).
//!
//! Each reconcile reads what the board needs judged, and starts a judge thread for each
//! need while fewer than [`JUDGES_AT_ONCE`] run:
//! - a task in `review` with no standing `review: pass` gets a review judge, in a worktree
//!   on the head of its pull request (or on its base branch when already merged);
//! - pending proposals get a verdict judge per parent task, at most
//!   [`JUDGE_TASKS_AT_ONCE`] proposals each;
//! - ready items on the feedback board get a triage judge;
//! - a board with a goal gets a goal judge once a task was finished and nothing is ready,
//!   in progress, in review or being judged.
//!
//! A home board that is not on autopilot gets the verdict judges alone ([`Judging`]).
//!
//! A task in `review` with a standing pass is closed in code: its pull request is read at
//! most every [`PR_READ_EVERY`], updated when behind, merged once every check passed, and
//! the task is finished with the judge's summary once the pull request is merged (or the
//! task has none) and its worker no longer runs.

use std::collections::{HashMap, HashSet};

use board_proto::{
    AskKind, AskStatus, CreateAsk, DeviceName, DeviceStatus, DoneTask, EvidenceKind, Judge,
    JudgeKind, NewEvidence, Note, RegisterJudge, RunFilter, RunOrigin, SUMMARY_CHARS_MAX,
    TaskDetail, TaskSize, UpdateTask,
};
use futures_util::future::join_all;

use super::*;
use crate::deterministic_runner::{StandingReview, standing_review};
use crate::gh::{
    Checks, Gh, MergeState, MergeSubmit, PrState, PullRequest, ReviewDecision, Updated,
    pull_request_url, pull_request_url_in, pull_request_urls_in, repo_of,
};

/// The most judges of one board at work at once; the rest wait, the oldest need first.
pub const JUDGES_AT_ONCE: usize = 2;

/// The most verdict judges at work at once on all the boards off autopilot together
/// ([`Judging::Verdicts`]). Such a board can hold hundreds of proposals that waited while
/// nothing judged them; this keeps that backlog to a part of the device's runs and of the
/// usage, and leaves the rest to the dispatched boards and the user's threads.
pub const HOME_VERDICTS_AT_ONCE: usize = 2;

/// The most proposals one verdict judge, or items one triage judge, is started for.
pub const JUDGE_TASKS_AT_ONCE: usize = 5;

/// How long a task whose judge ended waits for another judge of that kind, unless the task
/// changed since: a judge that ended without its judgment is not started again at once.
pub const JUDGE_RETRY: TimeDelta = TimeDelta::minutes(30);

/// How long a judgment waits after a start that made no thread.
pub const JUDGE_START_RETRY: TimeDelta = TimeDelta::minutes(5);

/// How long a started judge may stay unregistered before the dispatcher gives it up.
pub const JUDGE_REGISTER_WAIT: TimeDelta = TimeDelta::minutes(10);

/// The shortest time between two reads of one task's pull request.
pub const PR_READ_EVERY: TimeDelta = TimeDelta::minutes(2);

/// Deferred merge reason recorded when GitHub transiently reports `UNKNOWN` mergeability
/// while recomputing after a push or base-branch merge (matches
/// `board-server/src/ops/dispatch.rs::MERGE_REASON_COMPUTING_MERGEABILITY`).
pub(crate) const MERGE_REASON_COMPUTING_MERGEABILITY: &str =
    "waiting for GitHub to compute PR mergeability";

/// Deferred merge reason recorded when `gh pr merge` reports a merge is already in progress
/// (or already completed) on GitHub and the immediate `gh pr view` re-read still sees the PR
/// open (matches `board-server/src/ops/dispatch.rs::MERGE_REASON_ALREADY_IN_PROGRESS`).
pub(crate) const MERGE_REASON_ALREADY_IN_PROGRESS: &str =
    "merge already in progress on GitHub; waiting for merged state";

/// Trail Rule `note` prefix posted once per `(pr_url, head_oid)` when `advance_pr` defers
/// a passed PR on a recognized GitHub Actions billing/budget refusal without charging the
/// 30-minute `review: void` hold cap.
pub(crate) const BILLING_REFUSAL_HOLD_NOTE_PREFIX: &str =
    "note: merge deferred (GitHub Actions billing refusal; review: pass preserved):";

/// Marker included in Trail Rule `decision: review: pass` notes recorded when clean base
/// merges carry forward a prior standing `review: pass` at $0 via identical `git patch-id`.
pub(crate) const PATCH_ID_CARRYOVER_MARKER: &str = "patch-id carryover:";

/// Timeout for read-only git commands used by deterministic `patch-id` carryover checks.
const PATCH_ID_GIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// How long a merge hold (failed checks, a pull request that stays a draft, or GitHub
/// holding the merge in [`MergeState::Waits`] after checks pass) may last on one head
/// commit before the dispatcher voids the pass and reopens the task (or wakes the user
/// when only a human review is missing).
pub const PR_HOLD_WAIT: TimeDelta = TimeDelta::minutes(30);

/// How long the dispatcher waits for a task in `review` without a recorded PR or pushed
/// worker branch on `origin` before falling back to the repository's default base.
pub const REVIEW_PR_WAIT: TimeDelta = TimeDelta::minutes(2);

/// Default maximum seconds (15 minutes) the dispatcher defers spawning a pre-merge `Review`
/// judge while an open pull request's CI checks are still `Checks::Pending`.
pub const REVIEW_CI_WAIT_DEFAULT_SECS: u64 = 15 * 60;

/// Default bounded wait cap (15 minutes) for pending PR checks before spawning a pre-merge
/// `Review` judge so stuck CI never deadlocks.
pub const REVIEW_CI_WAIT: TimeDelta = TimeDelta::minutes(15);

/// Poll interval (60 seconds) while deferring a pre-merge `Review` on pending CI or after
/// deterministically updating a behind PR branch.
pub const REVIEW_CI_POLL: TimeDelta = TimeDelta::seconds(60);

/// Reason prefix recorded on cancelled pre-review runs when the dispatcher deterministically
/// called `gh pr update-branch` on a behind PR before spawning Review.
pub(crate) const REVIEW_BRANCH_UPDATED_REASON_PREFIX: &str = "updated behind PR branch";

/// A judge thread the dispatcher started, until its judge ends.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JudgeRun {
    pub board: BoardSlug,
    pub kind: JudgeKind,
    /// The tasks it judges (for a goal review, the single last finished task when known).
    #[serde(default)]
    pub tasks: Vec<TaskId>,
    /// Its thread or runner-native session id; `None` until `Runner::spawn` returns, as for
    /// a [`Worker`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<String>,
    /// Runner kind that owns this judge (`"t3"` when omitted in older state files).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
    /// Pre-assigned or resolved board [`AgentId`] when it differs from `<runner>:<thread>`
    /// (for example ACP runs whose `BOARD_AGENT` is pre-assigned before spawning).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// Daemon-managed worktree record id, when [`WorktreeManager`] created the worktree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_id: Option<String>,
    /// Path of the daemon-managed worktree, when [`WorktreeManager`] created it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<PathBuf>,
    /// Local run id in `daemon.db`'s `local_runs` table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub title: String,
    pub started_at: Timestamp,
    /// Whether the server has it as a judge of the board.
    #[serde(default)]
    pub registered: bool,
    /// Whether its thread is noted on the task it reviews.
    #[serde(default)]
    pub noted: bool,
    /// Custom worktree sentence for a review judge that did not start on a PR head, kept
    /// so a recovered start sends the same brief.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_note: Option<String>,
    /// True when a [`JudgeKind::Review`] run is an after-merge review judge checking
    /// `after merge:` acceptance checks after the PR merged (or `pr: none`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub after_merge: bool,
}

impl JudgeRun {
    fn same(&self, other: &JudgeRun) -> bool {
        self.board == other.board
            && self.title == other.title
            && self.started_at == other.started_at
    }

    fn names(&self) -> String {
        if self.tasks.is_empty() {
            return self.board.to_string();
        }
        let tasks: Vec<&str> = self.tasks.iter().map(TaskId::as_str).collect();
        tasks.join(", ")
    }
}

/// A task (or, for a goal review, a board) whose judge ended: no judge of that kind starts
/// for it before `until`, unless the task changed since. For a pending proposal whose
/// verdict judge ended without advancing a verdict (`hold_until_changed = true`), the hold
/// persists past `until` until the proposal or one of its blockers changes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JudgeRetry {
    pub until: Timestamp,
    /// The task's last update when the judge ended; `None` when it could not be read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<Timestamp>,
    /// When `true`, hold past `until` until the proposal changes (`updated_at`, notes, or
    /// blockers) or one of its undone blockers becomes `done` or `dropped`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hold_until_changed: bool,
    /// Latest note id on the proposal when the verdict judge ended (notes do not bump
    /// `task.updated_at`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_note_id: Option<i64>,
    /// Blocker ids on the proposal when the verdict judge ended.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blockers: Vec<TaskId>,
    /// Blocker ids that were not `done` when the verdict judge ended.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub undone_blockers: Vec<TaskId>,
}

impl JudgeRetry {
    /// A timed retry entry that expires at `until` unless the task's `updated_at` changes.
    pub fn timed(until: Timestamp, updated_at: Option<Timestamp>) -> Self {
        Self {
            until,
            updated_at,
            hold_until_changed: false,
            last_note_id: None,
            blockers: Vec::new(),
            undone_blockers: Vec::new(),
        }
    }
}

/// Why a passed pull request has been held from merging on one head commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeHoldKind {
    /// One or more checks on the head commit failed.
    FailedChecks,
    /// The pull request stayed a draft after attempting to mark it ready.
    Draft,
    /// Checks passed on a non-draft pull request, and GitHub requires a human review.
    ReviewRequired,
    /// Checks passed on a non-draft pull request, and a reviewer requested changes.
    ChangesRequested,
    /// Checks passed on a non-draft pull request, and GitHub held the merge for another reason.
    MergeWaits,
    /// GitHub persistently returned `UNKNOWN` mergeability on the head commit.
    UnknownMergeable,
}

/// A timed merge hold on one head commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeHold {
    pub kind: MergeHoldKind,
    pub head_oid: String,
    pub since: Timestamp,
}

/// What the dispatcher knows of the pull request of a task it closes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Merge {
    /// When it last read the pull request.
    pub read_at: Timestamp,
    /// The head commit whose failed checks it noted on the task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_head: Option<String>,
    /// The current merge hold on one head commit, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<MergeHold>,
}

impl Merge {
    pub(crate) fn new(read_at: Timestamp) -> Self {
        Self {
            read_at,
            failed_head: None,
            hold: None,
        }
    }

    /// Clears hold and failure tracking carried over from an earlier review round before
    /// `parked_at`.
    pub(crate) fn reset_if_before(&mut self, parked_at: Timestamp) {
        if self.read_at < parked_at {
            self.failed_head = None;
            self.hold = None;
        } else if self.hold.as_ref().is_some_and(|h| h.since < parked_at) {
            self.hold = None;
        }
    }

    /// Records or advances a timed hold of `kind` on `head_oid` at `now`.
    ///
    /// Returns `true` once the hold has lasted at least [`PR_HOLD_WAIT`].
    pub(crate) fn track_hold(
        &mut self,
        kind: MergeHoldKind,
        head_oid: &str,
        now: Timestamp,
    ) -> bool {
        let same = self
            .hold
            .as_ref()
            .is_some_and(|h| h.kind == kind && h.head_oid == head_oid);
        if !same {
            self.hold = Some(MergeHold {
                kind,
                head_oid: head_oid.to_owned(),
                since: now,
            });
            return false;
        }
        let hold = self.hold.as_mut().expect("checked above");
        if now < hold.since {
            hold.since = now;
            return false;
        }
        now - hold.since >= PR_HOLD_WAIT
    }

    pub(crate) fn clear_hold(&mut self) {
        self.hold = None;
    }
}

/// Outcome of handling an answered `dispatch:*` human-review ask.
pub(crate) enum DispatchAskOutcome {
    /// Task was moved back from `blocked` to `review` with its standing pass intact.
    ResumedReview,
    /// Pass was voided and the task was moved from `blocked` to `open`.
    Reopened,
    /// Task was no longer blocked on this ask (or has another open ask).
    Noop(String),
}

/// Whether `event` ends an earlier `review: pass`: a move to `doing` or `open`, or any move
/// to `review` other than a `dispatch:*` daemon returning a task from `blocked` after a
/// human-review ask was answered.
pub(crate) fn invalidates_review_pass(event: &board_proto::Event) -> bool {
    if event.event_type != EventType::TaskUpdated {
        return false;
    }
    match event.payload["to"].as_str() {
        Some("doing" | "open") => true,
        Some("review") => {
            !(event.payload["from"] == "blocked" && event.actor.starts_with("dispatch:"))
        }
        _ => false,
    }
}

/// Outcome of advancing one passed pull request toward its merge.
#[derive(Debug)]
pub(crate) enum AdvanceOutcome {
    /// The pull request is merged.
    Merged(PullRequest),
    /// The pass was voided and the task was set `open`.
    Reopened(String),
    /// The dispatcher created (or reused) an action ask for a required human review and moved
    /// the task to `blocked`.
    BlockedForReview { ask_id: i64, reason: String },
    /// The pull request is still waiting.
    Deferred {
        reason: String,
        head_sha: Option<String>,
    },
}

/// Whether the user's answer to a dispatcher review ask requests reopening the task for a worker.
pub(crate) fn answer_requests_reopen(answer: &str) -> bool {
    answer.trim().to_ascii_lowercase().starts_with("reopen")
}

/// Whether the user's answer to a dispatcher review ask requests re-running a review judge
/// in place (voiding the standing pass while keeping the task in `review`).
pub(crate) fn answer_requests_rereview(answer: &str) -> bool {
    let lower = answer.trim().to_ascii_lowercase();
    lower.starts_with("re-run review")
        || lower.starts_with("rerun review")
        || lower.starts_with("re-review")
}

/// Judge runs read one by one; those this version cannot read are skipped.
pub(super) fn lenient_judges<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Vec<JudgeRun>, D::Error> {
    let serde_json::Value::Array(runs) = serde_json::Value::deserialize(d)? else {
        return Ok(Vec::new());
    };
    Ok(runs
        .into_iter()
        .filter_map(|run| match serde_json::from_value(run) {
            Ok(run) => Some(run),
            Err(_) => {
                tracing::warn!("watch state: skipped a judge this version cannot read");
                None
            }
        })
        .collect())
}

/// Each judge retry read on its own, like the wake-ups.
pub(super) fn lenient_judge_retry<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<String, JudgeRetry>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the judge retry",
    ))
}

/// Each task's merge read on its own, like the wake-ups.
pub(super) fn lenient_merges<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<TaskId, Merge>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the merge",
    ))
}

/// What a reconcile does for a board's judgments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Judging {
    /// Every judge the board needs, and its reviewed tasks closed: a board this device
    /// dispatches.
    All,
    /// Verdict judges for the pending proposals, and nothing else: an active home board
    /// that is not on autopilot (the user's choice, ask #171 of agent-board-491).
    Verdicts,
}

/// Whether a review judge is running the initial pre-merge review or the post-merge
/// check pass after the PR merged (or `pr: none`).
#[derive(Debug, Clone)]
enum ReviewMode {
    PreMerge {
        /// Candidate pull request URLs extracted from the task's notes and evidence, newest
        /// first.
        pr_candidates: Vec<NotedPrCandidate>,
        /// Whether the current review attempt's notes explicitly declare `pr: none`.
        no_code: bool,
        /// The branch the dispatcher gave the worker (`task/<id>` or its time-suffixed
        /// form), tried on `origin` when no PR is recorded yet.
        worker_branch: Option<String>,
        /// When the task last moved to `review`.
        parked_at: Timestamp,
        /// Whether this review round already has an in-place re-review void, so
        /// `REVIEW_PR_WAIT` should be bypassed immediately.
        skip_pr_wait: bool,
    },
    AfterMerge {
        /// The pull request URL recorded on the task, if any.
        pr: Option<String>,
        /// Base branch recorded in the dispatcher's merged handoff note, if any.
        base_ref: Option<String>,
        /// Merge commit SHA recorded in the dispatcher's merged handoff note, if any.
        merge_commit: Option<String>,
    },
}

/// Extra context needed to choose the worktree base and brief for a review judge.
#[derive(Debug, Clone)]
struct ReviewWant {
    mode: ReviewMode,
}

/// Information returned by `close_reviewed` when a merged (or `pr: none`) task still has
/// `after merge:` checks that require an after-merge review judge.
#[derive(Debug, Clone)]
struct AfterMergeHandoff {
    pr: Option<String>,
    base_ref: Option<String>,
    merge_commit: Option<String>,
}

/// Whether `start_judge` actually launched a judge thread, deferred it for a tick, or
/// deterministically bounced a conflicting PR back to `open` without spawning a judge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartOutcome {
    Started,
    Waited,
    Bounced,
}

/// A judgment the board needs.
#[derive(Debug, Clone)]
struct Want {
    kind: JudgeKind,
    expedited: bool,
    tasks: Vec<TaskId>,
    title: String,
    /// Since when it has waited: the oldest goes first.
    since: Timestamp,
    /// Effective target repository for multi-repo Verdict batches.
    target_repo: Option<String>,
    /// Present for [`JudgeKind::Review`].
    review: Option<ReviewWant>,
}

/// The judges at work on a board.
struct AtWork {
    count: usize,
    tasks: Vec<(JudgeKind, TaskId)>,
}

impl AtWork {
    /// The server's running judges, and the runs it does not know yet.
    fn of(listed: &[Judge], runs: &[JudgeRun], slug: &BoardSlug) -> Self {
        let registered = listed.iter().filter(|j| j.running);
        let starting = runs.iter().filter(|r| r.board == *slug && !r.registered);
        let mut tasks: Vec<(JudgeKind, TaskId)> = registered
            .clone()
            .flat_map(|j| j.tasks.iter().map(|t| (j.kind, t.clone())))
            .collect();
        tasks.extend(
            starting
                .clone()
                .flat_map(|r| r.tasks.iter().map(|t| (r.kind, t.clone()))),
        );
        Self {
            count: registered.count() + starting.count(),
            tasks,
        }
    }

    fn judges(&self, kind: JudgeKind, task: &TaskId) -> bool {
        self.tasks.iter().any(|(k, t)| *k == kind && t == task)
    }

    fn running_tasks(&self, kind: JudgeKind) -> BTreeSet<TaskId> {
        self.tasks
            .iter()
            .filter(|(k, _)| *k == kind)
            .map(|(_, t)| t.clone())
            .collect()
    }
}

/// What the review notes of a task say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReviewVerdict {
    Pass,
    Fail,
    /// The dispatcher withdrew a pass: the pull request could not be merged.
    Void,
}

/// The verdict a note records: its text starts `review: pass`, `review: fail` or
/// `review: void`, after the note's kind when the author wrote it first.
pub(crate) fn review_verdict(text: &str) -> Option<ReviewVerdict> {
    let rest = after_review(text)?.to_lowercase();
    if rest.starts_with("pass") {
        Some(ReviewVerdict::Pass)
    } else if rest.starts_with("fail") {
        Some(ReviewVerdict::Fail)
    } else if rest.starts_with("void") {
        Some(ReviewVerdict::Void)
    } else {
        None
    }
}

/// The review verdict a `decision` note records, enforcing dispatcher provenance for
/// `review: void`.
///
/// Only a dispatcher (`dispatch:<device>`) writes `review: void`; a `review: void`
/// written by any other agent (the task owner, a review judge, or an unrelated agent) is
/// ignored so it neither withdraws a standing `review: pass` nor reopens a task in
/// `review`.
pub(crate) fn decision_review_verdict(note: &Note) -> Option<ReviewVerdict> {
    if note.kind != NoteKind::Decision {
        return None;
    }
    let verdict = review_verdict(&note.text)?;
    if verdict == ReviewVerdict::Void && note.agent.source() != AgentSource::Dispatch {
        return None;
    }
    Some(verdict)
}

/// The text after `review:` at the start of a note.
fn after_review(text: &str) -> Option<&str> {
    let mut text = text.trim_start();
    for kind in ["decision:", "finding:", "note:"] {
        if let Some(rest) = text.strip_prefix(kind) {
            text = rest.trim_start();
            break;
        }
    }
    Some(text.strip_prefix("review:")?.trim_start())
}

/// Where the review of a task in `review` stands.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Reviewed<'a> {
    /// A judge passed it, and nothing changed since: the dispatcher merges (if needed)
    /// and finishes it, or hands off to an after-merge review judge if `after merge:`
    /// checks are listed.
    Passed(&'a Note),
    /// A judge passed it with `after merge:` checks and the dispatcher already recorded
    /// the merge (`AFTER_MERGE_READY_NOTE`): an after-merge review judge runs next.
    NeedsAfterMerge(&'a Note),
    /// The dispatcher withdrew its pass and has not set it `open` yet.
    Withdrawn,
    /// It waits for a review judge.
    Waits,
}

/// The start of the note the dispatcher adds for the review judge it started.
pub(crate) const JUDGE_NOTE: &str = "note: the dispatcher started a review judge for this task:";

/// The start of the Trail Rule note the dispatcher adds once a passed task's PR merged
/// (or had `pr: none`) and its `review: pass` note listed `after merge:` checks.
pub(crate) const AFTER_MERGE_READY_NOTE: &str = "note: merged; waiting for after-merge checks";

/// The start of the Trail Rule note the dispatcher adds when a board with
/// `deploy_mode = manual` skips `after merge:` checks and closes the task on PR merge.
pub(crate) const MANUAL_DEPLOY_SKIP_NOTE_PREFIX: &str =
    "note: board deploy_mode=manual; skipped post-merge checks";

/// Prefix for the Trail Rule `decision` note the dispatcher writes to void a standing
/// `review: pass` in place (keeping the task in `review`, never releasing it to `open`)
/// so `board-server` schedules a fresh review judge.
pub(crate) const REVIEW_VOID_REREVIEW_PREFIX: &str = "decision: review: void (re-review).";

/// Whether `note` is an authoritative dispatcher in-place re-review void
/// (`decision: review: void (re-review)…`), which invalidates a standing `review: pass`
/// while keeping the task in `review` instead of releasing it to `open`.
pub(crate) fn is_rereview_void_note(note: &Note) -> bool {
    if note.kind != NoteKind::Decision || note.agent.source() != AgentSource::Dispatch {
        return false;
    }
    after_review(&note.text)
        .is_some_and(|rest| rest.to_ascii_lowercase().starts_with("void (re-review)"))
}

/// Whether `detail` has a dispatcher in-place re-review void note at or after `since`.
pub(crate) fn has_rereview_void_since(detail: &TaskDetail, since: Timestamp) -> bool {
    detail
        .notes
        .iter()
        .any(|n| n.at >= since && is_rereview_void_note(n))
}

/// Whether `detail` already received a dispatcher in-place re-review void mentioning
/// `short_head` during the current review round (bounding stale-head re-reviews to at most
/// one per target PR head per round so a misbehaving judge can never loop indefinitely).
fn has_rereview_void_for_head(detail: &TaskDetail, short_head: &str) -> bool {
    if short_head.is_empty() {
        return false;
    }
    let round_start = review_round_started_at(detail);
    detail
        .notes
        .iter()
        .any(|n| n.at >= round_start && is_rereview_void_note(n) && n.text.contains(short_head))
}

/// Action taken by [`handle_unclear_pr`] when a standing `review: pass` names an unclear or
/// out-of-board PR URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UnclearPrAction {
    /// First unclear PR in this review round: posted finding and voided the standing pass in
    /// place (keeping task in `review`) for one automatic re-review.
    VoidedForReReview,
    /// Repeated unclear PR in the same review round: created (or reused) an action ask and
    /// moved the task to `blocked`.
    BlockedForAsk { ask_id: i64, reason: String },
}

/// Handles `PassedPr::Unclear(why)` uniformly across `DeterministicRunner` and the legacy
/// daemon: records a deduplicated Trail Rule finding note, voids the standing pass in place
/// for one automatic re-review on the first unclear PR in the current review round, and
/// escalates to `blocked` + `ask_user` on any repeat within the same review round.
pub(crate) async fn handle_unclear_pr(
    board: &Board,
    agent: &AgentId,
    client: &Client,
    detail: &TaskDetail,
    pass: &Note,
    why: &str,
) -> Result<UnclearPrAction> {
    let task = &detail.task;
    let round_start = review_round_started_at(detail);
    let already_noted = detail.notes.iter().any(|n| {
        n.kind == NoteKind::Finding
            && n.id > pass.id
            && n.at >= pass.at
            && n.text.starts_with(UNCLEAR_PR_NOTE_PREFIX)
    });
    if !already_noted {
        let text = clip_note(format!(
            "{UNCLEAR_PR_NOTE_PREFIX} {why}). Post a new `review: pass` note naming \
             a pull request in this board's repositories in a `pr:` line (or \
             verify/merge any out-of-board PR and record `pr: none`)."
        ));
        add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
    }
    let prior_unclear_in_round = detail.notes.iter().any(|n| {
        n.id < pass.id
            && n.at >= round_start
            && n.kind == NoteKind::Finding
            && n.agent.source() == AgentSource::Dispatch
            && n.text.starts_with(UNCLEAR_PR_NOTE_PREFIX)
    });
    if !prior_unclear_in_round {
        let void_why = format!(
            "Merge skipped (unclear pr: {why}). Voiding this review: pass in place \
             (keeping task in review) for one automatic re-review so a judge can \
             correct the `pr:` line (use a PR URL in this board's repositories, or \
             verify/merge any out-of-board PR and record `pr: none`)."
        );
        void_pass_for_rereview(agent, client, detail, pass, &void_why).await?;
        tracing::warn!(
            "{}: passed, but not merged or finished: {why}. Voided pass in place for one automatic re-review",
            task.id
        );
        return Ok(UnclearPrAction::VoidedForReReview);
    }
    let (ask_id, reason) = ask_for_unclear_pr(agent, client, board, task, why).await?;
    tracing::warn!(
        "{}: repeated unclear PR ({why}) after automatic re-review; blocked on ask #{ask_id}",
        task.id
    );
    Ok(UnclearPrAction::BlockedForAsk { ask_id, reason })
}

/// Voids a standing `review: pass` in place (keeping the task in `review`, never releasing
/// it to `open`) by writing a deduplicated Trail Rule `decision: review: void (re-review).`
/// note so `board-server` schedules a fresh review judge. Returns `Ok(true)` if a new note
/// was written or `Ok(false)` if `pass` was already voided for re-review.
pub(crate) async fn void_pass_for_rereview(
    agent: &AgentId,
    client: &Client,
    detail: &TaskDetail,
    pass: &Note,
    why: &str,
) -> Result<bool> {
    let already_voided = detail
        .notes
        .iter()
        .any(|n| n.id > pass.id && is_rereview_void_note(n));
    if already_voided {
        return Ok(false);
    }
    let text = clip_note(format!("{REVIEW_VOID_REREVIEW_PREFIX} {why}"));
    add_note(client, &detail.task.id, agent, NoteKind::Decision, text).await?;
    tracing::info!(
        "{}: voided standing pass #{} for in-place re-review: {why}",
        detail.task.id,
        pass.id
    );
    Ok(true)
}

/// The start of the Trail Rule note the dispatcher adds when a shared pull request's merge
/// is held waiting on one or more other tasks sharing that PR.
pub(crate) const SHARED_PR_HOLD_NOTE: &str = "note: merge held for shared PR";

/// Result of [`check_shared_pr_merge_gate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SharedPrGateOutcome {
    /// No other sharing task holds the merge; proceed to `advance_pr`.
    Clear,
    /// Held waiting on one or more sibling tasks (deduplicated Trail Rule hold note recorded).
    Held(String),
    /// `detail`'s own standing `review: pass` was stale relative to the open PR's current
    /// head and was voided in place for re-review (keeping `detail` in `review`).
    SelfReReviewRequested(String),
}

/// Structured metadata parsed from an [`AFTER_MERGE_READY_NOTE`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AfterMergeReadyInfo {
    pub pr_url: Option<String>,
    pub merge_commit: Option<String>,
    pub base_ref: Option<String>,
}

/// The standing review of `detail`'s task: its newest authoritative `review:` decision
/// note. A pass stands only when a review judge that `dispatcher` started for the task
/// wrote it, as the dispatcher's own note on the task names it, and the task has not
/// moved to `review` again since. A `review: void` is accepted only from a dispatcher
/// (`dispatch:<device>`).
fn reviewed<'a>(detail: &'a TaskDetail, dispatcher: &AgentId) -> Reviewed<'a> {
    let newest = detail
        .notes
        .iter()
        .rev()
        .find_map(|n| decision_review_verdict(n).map(|verdict| (n, verdict)));
    let Some((note, verdict)) = newest else {
        return Reviewed::Waits;
    };
    let parked_again = detail
        .history
        .iter()
        .any(|e| invalidates_review_pass(e) && e.at > note.at);
    if parked_again {
        return Reviewed::Waits;
    }
    let judge = format!("(agent {})", note.agent);
    let by_judge = detail.task.owner.as_ref() != Some(&note.agent)
        && detail.notes.iter().any(|n| {
            n.agent == *dispatcher && n.text.starts_with(JUDGE_NOTE) && n.text.ends_with(&judge)
        });
    match verdict {
        ReviewVerdict::Pass if by_judge => {
            if !after_merge_checks(&note.text).is_empty()
                && has_after_merge_ready_note_after(detail, note.id)
            {
                Reviewed::NeedsAfterMerge(note)
            } else {
                Reviewed::Passed(note)
            }
        }
        ReviewVerdict::Void if is_rereview_void_note(note) => Reviewed::Waits,
        ReviewVerdict::Void => Reviewed::Withdrawn,
        ReviewVerdict::Pass | ReviewVerdict::Fail => Reviewed::Waits,
    }
}

/// A `<name>: <value>` line of a pass note, as `prompts/judges/review.md` asks for them.
fn tagged<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let line = line.trim().trim_start_matches(['-', '*']).trim_start();
    Some(line.strip_prefix(name)?.strip_prefix(':')?.trim())
}

/// A `head: <sha>`, `head_oid: <sha>`, or `headRefOid: <sha>` tag line, case-insensitive
/// on the tag name.
fn tagged_head(line: &str) -> Option<&str> {
    let line = line.trim().trim_start_matches(['-', '*']).trim_start();
    let (tag, val) = line.split_once(':')?;
    let tag = tag.trim();
    if !tag.eq_ignore_ascii_case("head")
        && !tag.eq_ignore_ascii_case("head_oid")
        && !tag.eq_ignore_ascii_case("headrefoid")
    {
        return None;
    }
    Some(val.trim())
}

fn clean_sha_token(raw: &str) -> &str {
    raw.trim()
        .trim_matches(|c: char| matches!(c, '`' | '\'' | '"' | ',' | '.' | ';' | ')' | '('))
}

fn normalize_hex_sha(raw: &str) -> Option<&str> {
    let trimmed = clean_sha_token(raw);
    if (7..=40).contains(&trimmed.len()) && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(trimmed)
    } else {
        None
    }
}

/// The head commit SHA a `review: pass` note explicitly declares on a `head:` / `head_oid:`
/// / `headRefOid:` tag line, if any.
pub(crate) fn passed_head(pass: &Note) -> Option<String> {
    pass.text.lines().find_map(|line| {
        let val = tagged_head(line)?;
        let token = clean_sha_token(val.split_whitespace().next()?);
        if token.is_empty()
            || token.len() > 64
            || token.eq_ignore_ascii_case("none")
            || token.eq_ignore_ascii_case("n/a")
            || !token
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        {
            return None;
        }
        Some(token.to_owned())
    })
}

/// Whether two head commit identifiers refer to the same commit: exact match
/// (case-insensitive) or hex-SHA prefix match of at least 7 hex characters.
pub(crate) fn same_head_sha(a: &str, b: &str) -> bool {
    let a = clean_sha_token(a);
    let b = clean_sha_token(b);
    if a.is_empty() || b.is_empty() {
        return false;
    }
    if a.eq_ignore_ascii_case(b) {
        return true;
    }
    let (Some(a), Some(b)) = (normalize_hex_sha(a), normalize_hex_sha(b)) else {
        return false;
    };
    let (short, long) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    long.get(..short.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(short))
}

/// Whether `text` contains a standalone 7..=40-char hex token matching `head_oid`.
fn text_mentions_head_sha(text: &str, head_oid: &str) -> bool {
    let Some(target) = normalize_hex_sha(head_oid) else {
        return false;
    };
    text.split(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '_')))
        .filter_map(normalize_hex_sha)
        .any(|tok| same_head_sha(tok, target))
}

/// Classifies a substantive `verdict:` decision note into an accept (`true`) or decline
/// (`false`) vote, ignoring non-decisive notes such as `"No verdict yet"` or
/// `"verdict: pending"`.
fn legacy_verdict_vote(note: &Note) -> Option<bool> {
    if note.kind != NoteKind::Decision {
        return None;
    }
    let mut s = note.text.trim_start();
    if let Some(rest) = s.strip_prefix("decision:") {
        s = rest.trim_start();
    }
    let lower = s.to_ascii_lowercase();
    let rest = lower.strip_prefix("verdict:")?.trim_start();
    if rest.starts_with("accept") {
        Some(true)
    } else if rest.starts_with("tentative decline")
        || rest.starts_with("tentative cut")
        || rest.starts_with("decline")
        || rest.starts_with("merge")
    {
        Some(false)
    } else {
        None
    }
}

/// Whether the ended verdict judge left `detail` awaiting a 2nd independent judge or a 3rd
/// tie-breaking judge (so it must not be held indefinitely).
fn legacy_verdict_needs_another_judge(
    detail: &TaskDetail,
    started_at: Timestamp,
    run_agent: Option<&AgentId>,
) -> bool {
    let mut before: HashMap<&AgentId, bool> = HashMap::new();
    let mut during: HashMap<&AgentId, bool> = HashMap::new();
    for note in &detail.notes {
        let Some(accept) = legacy_verdict_vote(note) else {
            continue;
        };
        let in_run = note.at >= started_at && run_agent.is_none_or(|a| *a == note.agent);
        if in_run {
            during.insert(&note.agent, accept);
        } else {
            before.insert(&note.agent, accept);
        }
    }
    if !during.keys().any(|a| !before.contains_key(a)) {
        return false;
    }
    let mut combined = before;
    combined.extend(during);
    let total = combined.len();
    let accepts = combined.values().filter(|&&a| a).count();
    let declines = combined.values().filter(|&&a| !a).count();
    total == 1 || (total == 2 && accepts == 1 && declines == 1)
}

/// Whether `note` is a verdict, triage, or goal-review decision note rather than work or
/// code-review commentary on the task's own pull request.
fn is_non_work_decision_note(note: &Note) -> bool {
    if note.kind != NoteKind::Decision {
        return false;
    }
    let mut text = note.text.trim_start();
    if let Some(rest) = text.strip_prefix("decision:") {
        text = rest.trim_start();
    }
    let lower = text.to_ascii_lowercase();
    lower.starts_with("verdict:")
        || lower.starts_with("goal review:")
        || lower.starts_with("triage:")
}

/// Substring recorded by empty-worktree cleanup notes when a worker ended without commits.
const WORKER_STOPPED_WITHOUT_COMMITS_MARKER: &str = "worker stopped without commits";

/// Maximum number of transitive blocker hops inspected when checking whether another
/// `open` or `blocked` task is waiting on the merging task.
const MAX_SHARED_PR_BLOCKER_VISITS: usize = 64;

/// Whether `note` is a dispatcher empty-worktree cleanup note confirming the worker round
/// ended without producing any commits.
fn is_no_commit_worker_cleanup_note(note: &Note) -> bool {
    note.agent.source() == AgentSource::Dispatch
        && note.text.contains(WORKER_STOPPED_WITHOUT_COMMITS_MARKER)
}

/// The explicit pull request URL declared on a `pr: <url>` / `PR: <url>` tag line in `text`.
fn note_explicit_pr_url(text: &str, repos: &[String]) -> Option<String> {
    text.lines()
        .rev()
        .filter_map(tagged_pr)
        .find_map(|v| pull_request_url_in(v, repos))
}

/// The pull request URL a single note names: its `pr:` / `PR:` tag line first, else the last
/// PR URL in `repos` that the note mentions.
fn note_pr_url(text: &str, repos: &[String]) -> Option<String> {
    note_explicit_pr_url(text, repos).or_else(|| pull_request_url_in(text, repos))
}

/// Whether a task has ever reached `review` or received an authoritative `review:` verdict
/// (distinguishing a task reopened after review from an `open` task whose worker yielded
/// before ever submitting a PR for review).
fn has_review_round(detail: &TaskDetail) -> bool {
    detail
        .notes
        .iter()
        .any(|n| decision_review_verdict(n).is_some())
        || detail.history.iter().any(|e| {
            e.event_type == EventType::TaskUpdated && e.payload["to"].as_str() == Some("review")
        })
}

/// Whether a task has ever been worked on, reviewed, or given evidence (distinguishing a
/// reopened/active shared-PR task from an untouched open backlog item whose comment merely
/// cross-references a PR).
fn has_work_or_review_activity(detail: &TaskDetail) -> bool {
    detail.task.owner.is_some()
        || !detail.evidence.is_empty()
        || detail
            .notes
            .iter()
            .any(|n| decision_review_verdict(n).is_some())
        || detail.history.iter().any(|e| {
            matches!(e.event_type, EventType::TaskClaimed | EventType::TaskTaken)
                || (e.event_type == EventType::TaskUpdated
                    && matches!(e.payload["to"].as_str(), Some("doing" | "review")))
        })
}

/// Whether `detail` (another non-closed task on the same board) shares the open pull request
/// `target_url` (at `target_head_oid`), based on its standing pass, latest PR-bearing
/// worker/review note, or PR/commit evidence.
///
/// When `merging_task` is given, an `open` or `blocked` task that lists `merging_task` in
/// its `blockers` never shares the PR: it is waiting on `merging_task` to merge and close
/// `done`, so holding `merging_task` for it would deadlock. For an `open` task that has
/// never reached `review`, incidental prose URLs or short SHAs (such as a yield note citing
/// another task's PR) are ignored; only explicit `pr: <url>` / `PR: <url>` ownership lines
/// from a round that did not end without commits, or structured PR/commit evidence, match.
pub(crate) fn task_shares_pr(
    detail: &TaskDetail,
    target_url: &str,
    target_head_oid: &str,
    repos: &[String],
    standing_pass: Option<&Note>,
    merging_task: Option<&TaskId>,
) -> bool {
    if matches!(detail.task.status, TaskStatus::Done | TaskStatus::Dropped) || detail.task.proposal
    {
        return false;
    }
    if matches!(detail.task.status, TaskStatus::Open | TaskStatus::Blocked)
        && merging_task.is_some_and(|tid| detail.task.blockers.contains(tid))
    {
        return false;
    }
    if matches!(detail.task.status, TaskStatus::Open | TaskStatus::Blocked)
        && !has_work_or_review_activity(detail)
    {
        return false;
    }
    let norm_target = pull_request_url(target_url).unwrap_or_else(|| target_url.to_owned());
    if detail.task.status == TaskStatus::Review
        && let Some(pass) = standing_pass
    {
        match passed_pr(detail, pass, repos) {
            PassedPr::Url(url) => return url.eq_ignore_ascii_case(&norm_target),
            PassedPr::None => return false,
            PassedPr::Unclear(_) => {}
        }
    }
    let open_unreviewed = detail.task.status == TaskStatus::Open && !has_review_round(detail);
    let skip_no_commit_rounds =
        matches!(detail.task.status, TaskStatus::Open | TaskStatus::Blocked);
    let mut in_no_commit_round = false;
    for note in detail.notes.iter().rev() {
        if note.agent.source() == AgentSource::Dispatch {
            if skip_no_commit_rounds && is_no_commit_worker_cleanup_note(note) {
                in_no_commit_round = true;
                continue;
            }
            if note.text.starts_with(WORKER_NOTE_PREFIX) {
                in_no_commit_round = false;
                continue;
            }
            if !note.text.starts_with(AFTER_MERGE_READY_NOTE) {
                continue;
            }
            in_no_commit_round = false;
        }
        if decision_review_verdict(note).is_some() {
            in_no_commit_round = false;
        }
        if in_no_commit_round {
            continue;
        }
        if is_non_work_decision_note(note) {
            continue;
        }
        if has_pr_none(&note.text) {
            return false;
        }
        let url = if open_unreviewed {
            note_explicit_pr_url(&note.text, repos)
        } else {
            note_pr_url(&note.text, repos)
        };
        if let Some(url) = url {
            return url.eq_ignore_ascii_case(&norm_target);
        }
    }
    if detail.evidence.iter().any(|e| match e.kind {
        EvidenceKind::Pr => pull_request_url_in(&e.value, repos)
            .is_some_and(|u| u.eq_ignore_ascii_case(&norm_target)),
        EvidenceKind::Commit => same_head_sha(&e.value, target_head_oid),
        _ => false,
    }) {
        return true;
    }
    if open_unreviewed {
        return false;
    }
    let mut in_no_commit_round = false;
    for note in detail.notes.iter().rev() {
        if decision_review_verdict(note) == Some(ReviewVerdict::Void)
            && !is_rereview_void_note(note)
        {
            break;
        }
        if note.agent.source() == AgentSource::Dispatch {
            if skip_no_commit_rounds && is_no_commit_worker_cleanup_note(note) {
                in_no_commit_round = true;
                continue;
            }
            if note.text.starts_with(WORKER_NOTE_PREFIX) {
                in_no_commit_round = false;
                continue;
            }
            if !note.text.starts_with(AFTER_MERGE_READY_NOTE) {
                continue;
            }
            in_no_commit_round = false;
        }
        if decision_review_verdict(note).is_some() {
            in_no_commit_round = false;
        }
        if in_no_commit_round {
            continue;
        }
        if is_non_work_decision_note(note) {
            continue;
        }
        if text_mentions_head_sha(&note.text, target_head_oid) {
            return true;
        }
    }
    false
}

/// Whether `other` has `target` in its `blockers` directly or transitively through
/// non-closed intermediate blockers. Checks `known` (already-fetched task summaries/details)
/// before reading intermediate blockers from `client`.
async fn is_blocked_on(
    client: &Client,
    other: &TaskDetail,
    target: &TaskId,
    known: &mut HashMap<TaskId, (TaskStatus, Vec<TaskId>)>,
) -> Result<bool> {
    if other.task.blockers.is_empty() {
        return Ok(false);
    }
    if other.task.blockers.iter().any(|b| b == target) {
        return Ok(true);
    }
    let mut visited: BTreeSet<TaskId> = BTreeSet::new();
    visited.insert(other.task.id.clone());
    let mut stack: Vec<TaskId> = other.task.blockers.clone();
    while let Some(bid) = stack.pop() {
        if bid == *target {
            return Ok(true);
        }
        if !visited.insert(bid.clone()) {
            continue;
        }
        if visited.len() > MAX_SHARED_PR_BLOCKER_VISITS {
            break;
        }
        let (status, blockers) = if let Some((st, bs)) = known.get(&bid) {
            (*st, bs.clone())
        } else {
            match client.task(&bid).await {
                Ok(d) => {
                    let entry = (d.task.status, d.task.blockers);
                    known.insert(bid.clone(), entry.clone());
                    entry
                }
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => continue,
                Err(err) => {
                    return Err(err.context(format!(
                        "reading blocker {bid} of {} for shared-PR merge gate",
                        other.task.id
                    )));
                }
            }
        };
        if matches!(status, TaskStatus::Done | TaskStatus::Dropped) {
            continue;
        }
        for next in blockers {
            if next == *target {
                return Ok(true);
            }
            if !visited.contains(&next) {
                stack.push(next);
            }
        }
    }
    Ok(false)
}

fn latest_review_verdict(detail: &TaskDetail) -> Option<ReviewVerdict> {
    detail.notes.iter().rev().find_map(decision_review_verdict)
}

fn latest_review_verdict_in_round(detail: &TaskDetail) -> Option<ReviewVerdict> {
    let (note, verdict) = detail
        .notes
        .iter()
        .rev()
        .find_map(|n| decision_review_verdict(n).map(|v| (n, v)))?;
    let invalidated = detail
        .history
        .iter()
        .any(|e| invalidates_review_pass(e) && e.at > note.at);
    (!invalidated).then_some(verdict)
}

fn is_active_review_run(state: RunState) -> bool {
    matches!(
        state,
        RunState::Leased | RunState::Starting | RunState::Running | RunState::WaitingExternal
    )
}

/// Checks whether any other non-closed task on `board` shares open pull request `url` (at
/// `pr.head_oid`) and does not yet have a standing `review: pass` on the same head.
///
/// When all sharing tasks are parked in `review` (no sibling in `open`/`doing`/`blocked` or
/// running worker) and one or more have a standing `review: pass` on a stale head differing
/// from `pr.head_oid` (not a clean base merge), voids each stale pass in place via
/// [`void_pass_for_rereview`] (keeping the task in `review`) so `board-server` immediately
/// schedules a fresh review judge instead of deadlocking.
///
/// When held, records a deduplicated Trail Rule note (`SHARED_PR_HOLD_NOTE`) on
/// `detail.task.id` naming each holding task and its cause, and returns
/// `Ok(SharedPrGateOutcome::Held(reason))`. Returns `Ok(SharedPrGateOutcome::Clear)` when no
/// other task holds the merge. Propagates server read errors (fail-closed) so a transient
/// failure never merges a shared PR prematurely.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn check_shared_pr_merge_gate(
    board: &Board,
    agent: &AgentId,
    client: &Client,
    detail: &TaskDetail,
    pass: &Note,
    url: &str,
    pr: &PullRequest,
    git_dir: Option<&Path>,
    extra_running_reviews: &BTreeSet<TaskId>,
) -> Result<SharedPrGateOutcome> {
    let slug = &board.slug;
    let norm_url = pull_request_url(url).unwrap_or_else(|| url.to_owned());
    let head_query = normalize_hex_sha(&pr.head_oid).map(|h| h[..7].to_owned());

    let review_q = TaskQuery {
        board: Some(slug.clone()),
        status: Some(TaskStatus::Review),
        limit: Some(board_proto::TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let doing_q = TaskQuery {
        board: Some(slug.clone()),
        status: Some(TaskStatus::Doing),
        limit: Some(board_proto::TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let blocked_q = TaskQuery {
        board: Some(slug.clone()),
        status: Some(TaskStatus::Blocked),
        limit: Some(board_proto::TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let url_q = TaskQuery {
        board: Some(slug.clone()),
        closed: Some(false),
        q: Some(norm_url.clone()),
        limit: Some(board_proto::TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let active_runs_filter = RunFilter {
        board: Some(slug.clone()),
        kind: Some(RunKind::Review),
        active: Some(true),
        limit: Some(200),
        ..RunFilter::default()
    };

    let (review_res, doing_res, blocked_res, url_res, head_res, active_runs_res, legacy_judges_res) = tokio::join!(
        client.tasks(&review_q),
        client.tasks(&doing_q),
        client.tasks(&blocked_q),
        client.tasks(&url_q),
        async {
            match head_query {
                Some(q) => {
                    let query = TaskQuery {
                        board: Some(slug.clone()),
                        closed: Some(false),
                        q: Some(q),
                        limit: Some(board_proto::TASKS_LIMIT_MAX),
                        ..TaskQuery::default()
                    };
                    client.tasks(&query).await
                }
                None => Ok(Vec::new()),
            }
        },
        client.list_runs(&active_runs_filter),
        client.judges(slug),
    );

    let review_tasks = review_res.context("listing review tasks for shared-PR merge gate")?;
    let doing_tasks = doing_res.context("listing doing tasks for shared-PR merge gate")?;
    let blocked_tasks = blocked_res.context("listing blocked tasks for shared-PR merge gate")?;
    let url_tasks = url_res.context("searching PR URL tasks for shared-PR merge gate")?;
    let head_tasks = head_res.context("searching PR head tasks for shared-PR merge gate")?;
    let active_review_runs = match active_runs_res {
        Ok(runs) => runs,
        Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => Vec::new(),
        Err(err) => {
            return Err(err.context("listing active review runs for shared-PR merge gate"));
        }
    };
    let legacy_judges = match legacy_judges_res {
        Ok(judges) => judges,
        Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => Vec::new(),
        Err(err) => return Err(err.context("listing judges for shared-PR merge gate")),
    };

    let mut blocker_map: HashMap<TaskId, (TaskStatus, Vec<TaskId>)> = HashMap::new();
    let mut candidate_ids: BTreeSet<TaskId> = BTreeSet::new();
    for task in review_tasks
        .into_iter()
        .chain(doing_tasks)
        .chain(blocked_tasks)
        .chain(url_tasks)
        .chain(head_tasks)
    {
        blocker_map
            .entry(task.id.clone())
            .or_insert_with(|| (task.status, task.blockers.clone()));
        if task.id == detail.task.id
            || matches!(task.status, TaskStatus::Done | TaskStatus::Dropped)
            || task.proposal
            || task.any_word
            || (matches!(task.status, TaskStatus::Open | TaskStatus::Blocked)
                && task.blockers.contains(&detail.task.id))
        {
            continue;
        }
        candidate_ids.insert(task.id);
    }
    if candidate_ids.is_empty() {
        return Ok(SharedPrGateOutcome::Clear);
    }

    let mut running_reviews = extra_running_reviews.clone();
    for run in active_review_runs {
        if run.origin == RunOrigin::Managed
            && run.kind == RunKind::Review
            && is_active_review_run(run.state)
            && let Some(tid) = run.task_id
        {
            running_reviews.insert(tid);
        }
    }
    for judge in legacy_judges {
        if judge.running && judge.kind == JudgeKind::Review {
            running_reviews.extend(judge.tasks);
        }
    }

    let detail_results = join_all(
        candidate_ids
            .iter()
            .map(|cid| async move { (cid.clone(), client.task(cid).await) }),
    )
    .await;
    let mut details: Vec<TaskDetail> = Vec::with_capacity(candidate_ids.len());
    for (cid, res) in detail_results {
        match res {
            Ok(d) => {
                blocker_map.insert(d.task.id.clone(), (d.task.status, d.task.blockers.clone()));
                details.push(d);
            }
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => continue,
            Err(err) => {
                return Err(err.context(format!("reading {cid} for shared-PR merge gate")));
            }
        }
    }

    let might_match = |d: &TaskDetail| {
        d.notes.iter().any(|n| {
            note_pr_url(&n.text, &board.repos).is_some_and(|u| u.eq_ignore_ascii_case(&norm_url))
                || pull_request_url_in(&n.text, &board.repos)
                    .is_some_and(|u| u.eq_ignore_ascii_case(&norm_url))
                || text_mentions_head_sha(&n.text, &pr.head_oid)
        }) || d.evidence.iter().any(|e| match e.kind {
            EvidenceKind::Pr => pull_request_url_in(&e.value, &board.repos)
                .is_some_and(|u| u.eq_ignore_ascii_case(&norm_url)),
            EvidenceKind::Commit => same_head_sha(&e.value, &pr.head_oid),
            _ => false,
        })
    };

    let review_run_results = join_all(details.iter().map(|d| {
        let should_fetch = d.task.status == TaskStatus::Review && might_match(d);
        let tid = d.task.id.clone();
        async move {
            if !should_fetch {
                return Ok(Vec::new());
            }
            let filter = RunFilter {
                task: Some(tid.clone()),
                kind: Some(RunKind::Review),
                origin: Some(RunOrigin::Managed),
                limit: Some(50),
                ..RunFilter::default()
            };
            match client.list_runs(&filter).await {
                Ok(runs) => Ok(runs),
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => Ok(Vec::new()),
                Err(err) => {
                    Err(err.context(format!("listing review runs for {tid} in shared-PR gate")))
                }
            }
        }
    }))
    .await;

    let self_head = passed_head(pass);
    let short_head: String = pr.head_oid.chars().take(12).collect();
    let mut holds: Vec<(TaskId, String)> = Vec::new();
    let mut has_non_review_or_working_sibling = false;
    let mut stale_others: Vec<(usize, TaskDetail, Note, String)> = Vec::new();
    let mut self_stale_reason: Option<String> = None;

    for (other, runs_res) in details.into_iter().zip(review_run_results) {
        let other_runs = runs_res?;
        let standing = if other.task.status == TaskStatus::Review {
            standing_review(&other, &other_runs)
        } else {
            StandingReview::Waits
        };
        let standing_pass = match standing {
            StandingReview::Passed(p) => Some(p),
            _ => None,
        };
        if !task_shares_pr(
            &other,
            &norm_url,
            &pr.head_oid,
            &board.repos,
            standing_pass,
            Some(&detail.task.id),
        ) {
            continue;
        }
        if matches!(other.task.status, TaskStatus::Open | TaskStatus::Blocked)
            && is_blocked_on(client, &other, &detail.task.id, &mut blocker_map).await?
        {
            continue;
        }
        if running_reviews.contains(&other.task.id) {
            holds.push((other.task.id, "review judge running".to_owned()));
            continue;
        }
        match other.task.status {
            TaskStatus::Open => {
                has_non_review_or_working_sibling = true;
                let reason = match latest_review_verdict(&other) {
                    Some(ReviewVerdict::Fail) => "review: fail (reopened)",
                    Some(ReviewVerdict::Void) => "review: void (reopened)",
                    _ => "open (not passed)",
                };
                holds.push((other.task.id, reason.to_owned()));
            }
            TaskStatus::Doing => {
                has_non_review_or_working_sibling = true;
                let reason = match latest_review_verdict(&other) {
                    Some(ReviewVerdict::Fail) => "review: fail (in doing)",
                    _ => "in doing",
                };
                holds.push((other.task.id, reason.to_owned()));
            }
            TaskStatus::Blocked => {
                has_non_review_or_working_sibling = true;
                holds.push((other.task.id, "blocked".to_owned()));
            }
            TaskStatus::Review => {
                if let Some(owner) = other.task.owner.as_ref().filter(|o| *o != agent) {
                    let running = match client.agent_info(owner).await {
                        Ok(info) => info.state == AgentState::Running,
                        Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => false,
                        Err(err) => {
                            return Err(err.context(format!(
                                "reading owner {owner} of {} for shared-PR merge gate",
                                other.task.id
                            )));
                        }
                    };
                    if running {
                        has_non_review_or_working_sibling = true;
                        holds.push((other.task.id, format!("worker {owner} running")));
                        continue;
                    }
                }
                match standing {
                    StandingReview::Withdrawn => {
                        has_non_review_or_working_sibling = true;
                        holds.push((other.task.id, "review: void".to_owned()));
                    }
                    StandingReview::Waits => {
                        let reason = match latest_review_verdict_in_round(&other) {
                            Some(ReviewVerdict::Fail) => {
                                has_non_review_or_working_sibling = true;
                                "review: fail"
                            }
                            Some(ReviewVerdict::Void) => "re-review pending on new head",
                            _ => "no review: pass yet",
                        };
                        holds.push((other.task.id, reason.to_owned()));
                    }
                    StandingReview::Passed(other_pass) => {
                        let other_pass_cloned = other_pass.clone();
                        let other_head = passed_head(&other_pass_cloned);
                        match (&self_head, &other_head) {
                            (Some(sh), Some(oh))
                                if !Box::pin(shared_heads_match_or_clean_rebase(
                                    git_dir,
                                    &pr.base_ref,
                                    sh,
                                    oh,
                                ))
                                .await =>
                            {
                                let hold_idx = holds.len();
                                let other_id = other.task.id.clone();
                                holds.push((
                                    other_id.clone(),
                                    format!(
                                        "review: pass on head {oh} differs from {} head {sh}",
                                        detail.task.id
                                    ),
                                ));
                                if !pr.head_oid.is_empty() {
                                    let self_matches_pr =
                                        Box::pin(shared_heads_match_or_clean_rebase(
                                            git_dir,
                                            &pr.base_ref,
                                            sh,
                                            &pr.head_oid,
                                        ))
                                        .await;
                                    let other_matches_pr =
                                        Box::pin(shared_heads_match_or_clean_rebase(
                                            git_dir,
                                            &pr.base_ref,
                                            oh,
                                            &pr.head_oid,
                                        ))
                                        .await;
                                    if !self_matches_pr && self_stale_reason.is_none() {
                                        self_stale_reason = Some(format!(
                                            "Shared PR {norm_url} is now at commit {short_head} while {} passed on {sh} (differs from sibling {other_id} head {oh}). Voiding this stale review: pass in place (keeping task in review) so a review judge re-verifies {} on {short_head}.",
                                            detail.task.id, detail.task.id
                                        ));
                                    }
                                    if !other_matches_pr {
                                        stale_others.push((
                                            hold_idx,
                                            other,
                                            other_pass_cloned,
                                            oh.clone(),
                                        ));
                                    }
                                }
                            }
                            (Some(sh), None)
                                if !pr.head_oid.is_empty()
                                    && !Box::pin(shared_heads_match_or_clean_rebase(
                                        git_dir,
                                        &pr.base_ref,
                                        sh,
                                        &pr.head_oid,
                                    ))
                                    .await =>
                            {
                                holds.push((
                                    other.task.id,
                                    format!(
                                        "{} review: pass on head {sh} differs from PR head {short_head}",
                                        detail.task.id
                                    ),
                                ));
                                if self_stale_reason.is_none() {
                                    self_stale_reason = Some(format!(
                                        "Shared PR {norm_url} is now at commit {short_head} while {} passed on {sh}. Voiding this stale review: pass in place (keeping task in review) so a review judge re-verifies {} on {short_head}.",
                                        detail.task.id, detail.task.id
                                    ));
                                }
                            }
                            (None, Some(oh))
                                if !pr.head_oid.is_empty()
                                    && !Box::pin(shared_heads_match_or_clean_rebase(
                                        git_dir,
                                        &pr.base_ref,
                                        oh,
                                        &pr.head_oid,
                                    ))
                                    .await =>
                            {
                                let hold_idx = holds.len();
                                holds.push((
                                    other.task.id.clone(),
                                    format!(
                                        "review: pass on head {oh} differs from PR head {short_head}"
                                    ),
                                ));
                                stale_others.push((hold_idx, other, other_pass_cloned, oh.clone()));
                            }
                            _ => {}
                        }
                    }
                }
            }
            TaskStatus::Done | TaskStatus::Dropped => {}
        }
    }

    if holds.is_empty() {
        return Ok(SharedPrGateOutcome::Clear);
    }

    if !has_non_review_or_working_sibling {
        for (hold_idx, other_detail, other_pass, other_head) in stale_others {
            if has_rereview_void_for_head(&other_detail, &short_head) {
                holds[hold_idx].1.push_str(&format!(
                    "; stale head persisted after re-review on {short_head}"
                ));
                continue;
            }
            let why = format!(
                "Shared PR {norm_url} is now at commit {short_head} while {} passed on {other_head}. Voiding this stale review: pass in place (keeping task in review) so a review judge re-verifies {} on {short_head}.",
                other_detail.task.id, other_detail.task.id
            );
            void_pass_for_rereview(agent, client, &other_detail, &other_pass, &why).await?;
            holds[hold_idx]
                .1
                .push_str(&format!("; voided for re-review on {short_head}"));
        }
        if let Some(self_why) = self_stale_reason
            && !has_rereview_void_for_head(detail, &short_head)
        {
            void_pass_for_rereview(agent, client, detail, pass, &self_why).await?;
            return Ok(SharedPrGateOutcome::SelfReReviewRequested(self_why));
        }
    }

    let summary = holds
        .iter()
        .map(|(id, why)| format!("{id} ({why})"))
        .collect::<Vec<_>>()
        .join(", ");
    let note_text = clip_note(format!(
        "{SHARED_PR_HOLD_NOTE} {norm_url} at {short_head} ({} other task(s) not passed on this head): {summary}",
        holds.len()
    ));
    let latest_hold = detail.notes.iter().rev().find(|n| {
        n.id > pass.id
            && n.agent.source() == AgentSource::Dispatch
            && n.text.starts_with(SHARED_PR_HOLD_NOTE)
    });
    if latest_hold.is_none_or(|n| n.text != note_text) {
        add_note(
            client,
            &detail.task.id,
            agent,
            NoteKind::Note,
            note_text.clone(),
        )
        .await?;
    }
    tracing::info!("{}: {note_text}", detail.task.id);
    Ok(SharedPrGateOutcome::Held(note_text))
}

/// An `after merge: <check>` (or `after-merge: <check>`) tag line, case-insensitive on the
/// tag name.
fn tagged_after_merge(line: &str) -> Option<&str> {
    let line = line.trim().trim_start_matches(['-', '*']).trim_start();
    let (tag, val) = line.split_once(':')?;
    let tag = tag.trim();
    if !tag.eq_ignore_ascii_case("after merge") && !tag.eq_ignore_ascii_case("after-merge") {
        return None;
    }
    Some(val.trim())
}

/// The post-merge acceptance checks a pass note left for after the merge, one
/// `after merge: <check>` (or `after-merge: <check>`) line each. Blank, `none`, and `n/a`
/// values are ignored.
pub(crate) fn after_merge_checks(pass: &str) -> Vec<String> {
    pass.lines()
        .filter_map(|line| {
            let val = tagged_after_merge(line)?;
            let norm = val.trim_end_matches(['.', ',', ';']);
            if norm.is_empty()
                || norm.eq_ignore_ascii_case("none")
                || norm.eq_ignore_ascii_case("n/a")
            {
                None
            } else {
                Some(val.to_owned())
            }
        })
        .collect()
}

/// Formats the Trail Rule note written once a passed task's PR merged (or had `pr: none`)
/// and its `review: pass` note listed `after merge:` checks.
pub(crate) fn format_after_merge_ready_note(
    pass_id: i64,
    merged: Option<&PullRequest>,
    left: &[String],
) -> String {
    let mut lines = vec![format!("{AFTER_MERGE_READY_NOTE} (pass #{pass_id}):")];
    match merged {
        Some(pr) => {
            lines.push(format!("pr: {}", pr.url));
            if let Some(commit) = pr.merge_commit.as_deref().filter(|c| !c.is_empty()) {
                lines.push(format!("commit: {commit}"));
            }
            if !pr.base_ref.is_empty() {
                lines.push(format!("base: {}", pr.base_ref));
            }
        }
        None => {
            lines.push("pr: none".to_owned());
        }
    }
    for check in left {
        lines.push(format!("left: {check}"));
    }
    clip_note(lines.join("\n"))
}

/// Parses PR URL, merge commit, and base branch from an [`AFTER_MERGE_READY_NOTE`] body.
fn parse_after_merge_ready_note(text: &str) -> AfterMergeReadyInfo {
    let pr_url = text.lines().find_map(|l| tagged(l, "pr")).and_then(|v| {
        if v.trim_end_matches('.').eq_ignore_ascii_case("none") {
            None
        } else {
            pull_request_url(v)
        }
    });
    let merge_commit = text
        .lines()
        .find_map(|l| tagged(l, "commit"))
        .filter(|v| !v.is_empty())
        .map(ToOwned::to_owned);
    let base_ref = text
        .lines()
        .find_map(|l| tagged(l, "base"))
        .filter(|v| !v.is_empty())
        .map(ToOwned::to_owned);
    AfterMergeReadyInfo {
        pr_url,
        merge_commit,
        base_ref,
    }
}

/// Whether a dispatcher (`dispatch:*`) has written [`AFTER_MERGE_READY_NOTE`] on `detail`
/// after `pass_id`.
pub(crate) fn has_after_merge_ready_note_after(detail: &TaskDetail, pass_id: i64) -> bool {
    detail.notes.iter().any(|n| {
        n.id > pass_id
            && n.agent.source() == AgentSource::Dispatch
            && n.text.starts_with(AFTER_MERGE_READY_NOTE)
    })
}

/// Returns metadata from the newest [`AFTER_MERGE_READY_NOTE`] written by a dispatcher
/// after `pass_id`, if any.
pub(crate) fn after_merge_ready_info(
    detail: &TaskDetail,
    pass_id: i64,
) -> Option<AfterMergeReadyInfo> {
    detail
        .notes
        .iter()
        .rev()
        .find(|n| {
            n.id > pass_id
                && n.agent.source() == AgentSource::Dispatch
                && n.text.starts_with(AFTER_MERGE_READY_NOTE)
        })
        .map(|n| parse_after_merge_ready_note(&n.text))
}

/// Collects all [`AFTER_MERGE_READY_NOTE`] notes written by a dispatcher in the current
/// review round strictly before `pass_id` (newest first, stopping if the task re-entered
/// `review` or had a `review: fail` / `review: void` decision in between).
fn prior_after_merge_ready_notes(detail: &TaskDetail, pass_id: i64) -> Vec<&Note> {
    let mut found = Vec::new();
    for note in detail.notes.iter().rev() {
        if note.id >= pass_id {
            continue;
        }
        let parked_after = detail
            .history
            .iter()
            .any(|e| invalidates_review_pass(e) && e.at > note.at);
        if parked_after {
            break;
        }
        if matches!(
            decision_review_verdict(note),
            Some(ReviewVerdict::Fail | ReviewVerdict::Void)
        ) && !is_rereview_void_note(note)
        {
            break;
        }
        if note.agent.source() == AgentSource::Dispatch
            && note.text.starts_with(AFTER_MERGE_READY_NOTE)
        {
            found.push(note);
        }
    }
    found
}

/// Finds the newest [`AFTER_MERGE_READY_NOTE`] written in the same review round strictly
/// before `pass_id`.
fn prior_after_merge_ready_note(detail: &TaskDetail, pass_id: i64) -> Option<&Note> {
    prior_after_merge_ready_notes(detail, pass_id)
        .into_iter()
        .next()
}

/// If an [`AFTER_MERGE_READY_NOTE`] already ran earlier in the current review round before
/// `pass_id`, returns `Some(pr_url_or_none)` as the authoritative PR recorded for that
/// handoff.
pub(crate) fn prior_after_merge_ready_pr(
    detail: &TaskDetail,
    pass_id: i64,
) -> Option<Option<String>> {
    prior_after_merge_ready_note(detail, pass_id)
        .map(|n| parse_after_merge_ready_note(&n.text).pr_url)
}

/// Whether handing off `pass_id` (which still lists `after merge:` checks) would repeat an
/// after-merge handoff in the same review round: true when an [`AFTER_MERGE_READY_NOTE`]
/// already ran in this round and either `current_pr` is `None`, matches any previously
/// handed-off PR in this round, or two handoffs already ran in this round.
pub(crate) fn after_merge_loop_detected(
    detail: &TaskDetail,
    pass_id: i64,
    current_pr: Option<&str>,
) -> bool {
    let prior = prior_after_merge_ready_notes(detail, pass_id);
    if prior.is_empty() {
        return false;
    }
    let Some(url) = current_pr else {
        return true;
    };
    if prior.len() >= 2 {
        return true;
    }
    prior
        .iter()
        .any(|n| parse_after_merge_ready_note(&n.text).pr_url.as_deref() == Some(url))
}

/// Returns the newest `review: pass` decision note in the current review round that lists
/// `after merge:` checks and is already followed by a dispatcher's
/// [`AFTER_MERGE_READY_NOTE`]. Used as a fallback in pull dispatch when the server
/// authorized a legacy review judge via `judges`/`board_updated` without a `JUDGE_NOTE`.
pub(crate) fn pending_after_merge_pass(detail: &TaskDetail) -> Option<&Note> {
    let newest = detail
        .notes
        .iter()
        .rev()
        .find_map(|n| decision_review_verdict(n).map(|verdict| (n, verdict)))?;
    let (note, verdict) = newest;
    if verdict != ReviewVerdict::Pass {
        return None;
    }
    let parked_again = detail
        .history
        .iter()
        .any(|e| invalidates_review_pass(e) && e.at > note.at);
    if parked_again || detail.task.owner.as_ref() == Some(&note.agent) {
        return None;
    }
    (!after_merge_checks(&note.text).is_empty()
        && has_after_merge_ready_note_after(detail, note.id))
    .then_some(note)
}

/// Collects check evidence for a finishing `pass` note: when `pass` concludes an
/// after-merge review round (preceded by an [`AFTER_MERGE_READY_NOTE`] in the same review
/// round), includes both the pre-merge pass's checks and `pass`'s checks, deduplicated in
/// order.
pub(crate) fn collect_pass_checks(detail: &TaskDetail, pass: &Note) -> Vec<NewEvidence> {
    let mut checks = Vec::new();
    if let Some(ready) = prior_after_merge_ready_note(detail, pass.id) {
        let pre_pass = detail.notes.iter().rev().find(|n| {
            n.id < ready.id
                && n.kind == NoteKind::Decision
                && review_verdict(&n.text) == Some(ReviewVerdict::Pass)
                && !detail
                    .history
                    .iter()
                    .any(|e| invalidates_review_pass(e) && e.at > n.at)
        });
        if let Some(pre) = pre_pass {
            for check in passed_checks(&pre.text) {
                if !checks
                    .iter()
                    .any(|c: &NewEvidence| c.value == check.value && c.exit_code == check.exit_code)
                {
                    checks.push(check);
                }
            }
        }
    }
    for check in passed_checks(&pass.text) {
        if !checks
            .iter()
            .any(|c: &NewEvidence| c.value == check.value && c.exit_code == check.exit_code)
        {
            checks.push(check);
        }
    }
    checks
}

/// The pull request a review passed.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PassedPr {
    Url(String),
    /// The task has none.
    None,
    /// The notes name one the dispatcher must not merge, or cannot read: why.
    Unclear(String),
}

/// The pull request the review passed: the pass note's `pr:` line, else the last pull
/// request it links, else the one in the task owner's newest note before it. `pr: none`
/// is none. It must be in one of the board's `repos`, when the board lists any.
pub(crate) fn passed_pr(detail: &TaskDetail, pass: &Note, repos: &[String]) -> PassedPr {
    let named = pass.text.lines().find_map(|l| tagged(l, "pr"));
    if named.is_some_and(|n| n.trim_end_matches('.').eq_ignore_ascii_case("none")) {
        return PassedPr::None;
    }
    let url = named
        .and_then(pull_request_url)
        .or_else(|| pull_request_url(&pass.text))
        .or_else(|| {
            // When this pass concludes an after-merge review round, the dispatcher's
            // `AFTER_MERGE_READY_NOTE` authoritatively recorded the PR (or `pr: none`), so
            // consult it before older task-owner notes that might cite an unrelated PR.
            if let Some(recorded) = prior_after_merge_ready_pr(detail, pass.id) {
                return recorded;
            }
            detail
                .notes
                .iter()
                .rev()
                .filter(|n| n.id < pass.id && Some(&n.agent) == detail.task.owner.as_ref())
                .find_map(|n| pull_request_url(&n.text))
        });
    match (url, named) {
        (Some(url), _) => {
            let known = repos.is_empty()
                || repo_of(&url).is_some_and(|r| repos.iter().any(|k| k.eq_ignore_ascii_case(&r)));
            if known {
                PassedPr::Url(url)
            } else {
                PassedPr::Unclear(format!("{url} is in none of the board's repositories"))
            }
        }
        (None, Some(named)) => PassedPr::Unclear(format!(
            "its pass note names the pull request `{named}`, not by its URL"
        )),
        (None, None) => PassedPr::None,
    }
}

/// A `pr: <value>` (or `PR: <value>`) tag line, case-insensitive on the tag name, with
/// optional leading `-` or `*` bullet.
fn tagged_pr(line: &str) -> Option<&str> {
    let line = line.trim().trim_start_matches(['-', '*']).trim_start();
    let (tag, val) = line.split_once(':')?;
    if !tag.trim().eq_ignore_ascii_case("pr") {
        return None;
    }
    Some(val.trim())
}

/// How a candidate pull request URL was discovered on a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotedPrSource {
    /// Explicitly associated with the task via a `pr: <url>` tag line or structured
    /// `EvidenceKind::Pr` evidence. Accepted even when its head branch names another task
    /// (for example, a shared PR serving multiple tasks).
    Explicit,
    /// Scraped from free-form prose in a note. Must not belong to another task's
    /// `task/<other-id>` head branch.
    FreeForm,
}

/// A candidate pull request URL discovered on a task, together with how strongly it is
/// associated with the task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NotedPrCandidate {
    pub url: String,
    pub source: NotedPrSource,
}

/// Outcome of resolving a task's candidate PR URLs against GitHub.
#[derive(Debug)]
pub(crate) enum ResolvedTaskPr {
    /// A PR associated with this task was found and read via `gh pr view`.
    Found { url: String, pr: PullRequest },
    /// At least one candidate PR URL could not be read via `gh pr view` (and no other
    /// candidate matched the task); keeps the newest read error so review dispatch falls
    /// back with context instead of spinning in `REVIEW_PR_WAIT`.
    ReadError { url: String, error: String },
    /// No candidate PR belonged to this task (either none was noted, or every free-form URL
    /// belonged to another task's `task/<other-id>` branch).
    None,
}

/// Candidate pull request URLs on `detail` in one of the board's `repos` (or any repository
/// when `repos` is empty), newest first, distinguishing explicit `pr: <url>` / structured
/// `EvidenceKind::Pr` associations from free-form URLs scraped from note prose.
///
/// Skips non-work decision notes (`verdict:`, `goal review:`, `triage:`), dispatcher notes
/// other than [`AFTER_MERGE_READY_NOTE`], and notes declaring `pr: none`. Within a single
/// note that carries an explicit `pr: <url>` tag line in `repos`, only those explicit URLs
/// are extracted so provenance links elsewhere in the same note are ignored.
pub(crate) fn noted_pr_candidates(detail: &TaskDetail, repos: &[String]) -> Vec<NotedPrCandidate> {
    let mut raw: Vec<(Timestamp, u8, usize, usize, NotedPrCandidate)> = Vec::new();
    for (idx, note) in detail.notes.iter().enumerate() {
        if note.agent.source() == AgentSource::Dispatch
            && !note.text.starts_with(AFTER_MERGE_READY_NOTE)
        {
            continue;
        }
        if is_non_work_decision_note(note) || has_pr_none(&note.text) {
            continue;
        }
        let explicit: Vec<String> = note
            .text
            .lines()
            .rev()
            .filter_map(tagged_pr)
            .flat_map(|v| pull_request_urls_in(v, repos).into_iter().rev())
            .collect();
        if !explicit.is_empty() {
            for (sub_idx, url) in explicit.into_iter().enumerate() {
                raw.push((
                    note.at,
                    1,
                    idx,
                    usize::MAX - sub_idx,
                    NotedPrCandidate {
                        url,
                        source: NotedPrSource::Explicit,
                    },
                ));
            }
        } else {
            for (sub_idx, url) in pull_request_urls_in(&note.text, repos)
                .into_iter()
                .rev()
                .enumerate()
            {
                raw.push((
                    note.at,
                    0,
                    idx,
                    usize::MAX - sub_idx,
                    NotedPrCandidate {
                        url,
                        source: NotedPrSource::FreeForm,
                    },
                ));
            }
        }
    }
    for (idx, ev) in detail.evidence.iter().enumerate() {
        if ev.kind != EvidenceKind::Pr {
            continue;
        }
        for (sub_idx, url) in pull_request_urls_in(&ev.value, repos)
            .into_iter()
            .rev()
            .enumerate()
        {
            raw.push((
                ev.at,
                2,
                idx,
                usize::MAX - sub_idx,
                NotedPrCandidate {
                    url,
                    source: NotedPrSource::Explicit,
                },
            ));
        }
    }
    raw.sort_by_key(|a| std::cmp::Reverse((a.0, a.1, a.2, a.3)));
    let mut out: Vec<NotedPrCandidate> = Vec::new();
    for (_, _, _, _, cand) in raw {
        if let Some(existing) = out
            .iter_mut()
            .find(|c| c.url.eq_ignore_ascii_case(&cand.url))
        {
            if cand.source == NotedPrSource::Explicit {
                existing.source = NotedPrSource::Explicit;
            }
        } else {
            out.push(cand);
        }
    }
    out
}

/// Whether `pr` is associated with `task`: always true for an explicit `pr: <url>` line or
/// structured `EvidenceKind::Pr`, and true for a free-form note citation unless
/// `pr.head_ref` names another task on the same board (`task/<other-id>`).
///
/// Checking `owner.board() == task.board()` avoids misclassifying arbitrary human/test
/// branches such as `task/issue-42` or `task/phase-2` as belonging to another board's task.
pub(crate) fn pr_belongs_to_task(task: &TaskId, source: NotedPrSource, pr: &PullRequest) -> bool {
    match source {
        NotedPrSource::Explicit => true,
        NotedPrSource::FreeForm => match crate::worktree::task_branch_id(&pr.head_ref) {
            Some(owner) if owner.board() == task.board() => owner == *task,
            _ => true,
        },
    }
}

/// Resolves the first candidate PR URL associated with `task` by inspecting its GitHub
/// metadata via `gh.view`. Unrelated PRs cited in free-form notes whose head branch belongs
/// to another task (`task/<other-id>`) are skipped so review and worker dispatch never
/// check out another task's PR.
pub(crate) async fn resolve_task_pr(
    gh: &dyn Gh,
    project: &Path,
    task: &TaskId,
    candidates: &[NotedPrCandidate],
) -> ResolvedTaskPr {
    let mut first_err: Option<(String, String)> = None;
    for candidate in candidates {
        match gh.view(project, &candidate.url).await {
            Ok(pr) => {
                if pr_belongs_to_task(task, candidate.source, &pr) {
                    return ResolvedTaskPr::Found {
                        url: candidate.url.clone(),
                        pr,
                    };
                }
                tracing::info!(
                    "{task}: ignoring unrelated PR {} from free-form note (head branch `{}` belongs to another task)",
                    candidate.url,
                    pr.head_ref,
                );
            }
            Err(err) => {
                first_err.get_or_insert_with(|| (candidate.url.clone(), format!("{err:#}")));
            }
        }
    }
    match first_err {
        Some((url, error)) => ResolvedTaskPr::ReadError { url, error },
        None => ResolvedTaskPr::None,
    }
}

/// Whether `text` has a `pr: none` tag line (e.g. `pr: none`, `- pr: none`, `* PR: none.`),
/// matching [`passed_pr`]'s line format so prose merely discussing `pr: none` does not match.
fn has_pr_none(text: &str) -> bool {
    text.lines().any(|line| {
        tagged_pr(line).is_some_and(|v| {
            v.trim_end_matches(['.', ',', ';'])
                .eq_ignore_ascii_case("none")
        })
    })
}

/// Whether the current review attempt's notes explicitly declare `pr: none` on a `pr:` line.
/// Scans backward until the newest dispatcher worker-start note, any prior `review:`
/// decision note (`pass`, `fail` or `void`), or a newer note naming a same-repo PR URL
/// without `pr: none`, so an older round's `pr: none` never suppresses a later code attempt
/// while a current `pr: none` overrides earlier or related PR citations.
pub(crate) fn noted_pr_none(detail: &TaskDetail, repos: &[String]) -> bool {
    for note in detail.notes.iter().rev() {
        if note.agent.source() == AgentSource::Dispatch {
            if note.text.starts_with(WORKER_NOTE_PREFIX) {
                break;
            }
            continue;
        }
        if note.kind == NoteKind::Decision && review_verdict(&note.text).is_some() {
            break;
        }
        if is_non_work_decision_note(note) {
            continue;
        }
        if has_pr_none(&note.text) {
            return true;
        }
        if pull_request_url_in(&note.text, repos).is_some() {
            return false;
        }
    }
    false
}

/// The branch the dispatcher last gave a worker for `detail`'s task, from its worker-start
/// note. Returns `Some(None)` when the newest dispatcher start note ran in-place without a
/// branch, and `None` when no dispatcher start note exists.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn noted_worker_branch(detail: &TaskDetail) -> Option<Option<String>> {
    for note in detail.notes.iter().rev() {
        if note.agent.source() != AgentSource::Dispatch {
            continue;
        }
        if let Some(rest) = note.text.strip_prefix(WORKER_NOTE_BRANCH) {
            let branch = rest.split_once(": ").map(|(b, _)| b.trim())?;
            if crate::worktree::valid_branch_name(branch) {
                return Some(Some(branch.to_owned()));
            }
            return Some(None);
        }
        if note.text.starts_with(WORKER_NOTE_IN_PLACE) {
            return Some(None);
        }
    }
    None
}

/// All distinct valid branches the dispatcher previously gave workers for `detail`'s task,
/// newest first. Returns `Some(vec![])` when the newest dispatcher start note ran in-place
/// (no branch), and `None` when no dispatcher start note exists.
///
/// Collecting every noted branch (not only the single newest note) ensures that if an earlier
/// orphaned worker pushed commits on a timestamped branch `task/<id>-<ts1>` and a later retry
/// died before pushing `task/<id>-<ts2>`, resuming still discovers `task/<id>-<ts1>`.
pub(crate) fn noted_worker_branches(detail: &TaskDetail) -> Option<Vec<String>> {
    let mut found_any_start_note = false;
    let mut branches = Vec::new();
    let mut seen = BTreeSet::new();
    for note in detail.notes.iter().rev() {
        if note.agent.source() != AgentSource::Dispatch {
            continue;
        }
        if let Some(rest) = note.text.strip_prefix(WORKER_NOTE_BRANCH) {
            found_any_start_note = true;
            if let Some((b, _)) = rest.split_once(": ") {
                let branch = b.trim();
                if crate::worktree::valid_branch_name(branch) && seen.insert(branch.to_owned()) {
                    branches.push(branch.to_owned());
                }
            }
            continue;
        }
        if let Some(rest) = note.text.strip_prefix(super::FORCED_SHUTDOWN_TRAIL_PREFIX) {
            if let Some(after_worker) = rest.strip_prefix(" in-flight managed worker run ") {
                let header = after_worker
                    .split_once(" -> ")
                    .map_or(after_worker, |(head, _)| head);
                if let Some((_, after)) = header.split_once(" on branch `")
                    && let Some((b, _)) = after.split_once('`')
                {
                    let branch = b.trim();
                    if crate::worktree::valid_branch_name(branch) {
                        found_any_start_note = true;
                        if seen.insert(branch.to_owned()) {
                            branches.push(branch.to_owned());
                        }
                    }
                }
            }
            continue;
        }
        if note.text.starts_with(WORKER_NOTE_IN_PLACE) {
            if !found_any_start_note {
                return Some(Vec::new());
            }
            found_any_start_note = true;
        }
    }
    found_any_start_note.then_some(branches)
}

/// When `detail`'s task last moved into `review`: its newest `task_updated` event moving to
/// `review`, else `task.updated_at`.
pub(crate) fn parked_in_review_at(detail: &TaskDetail) -> Timestamp {
    detail
        .history
        .iter()
        .rev()
        .find(|e| e.event_type == EventType::TaskUpdated && e.payload["to"] == "review")
        .map_or(detail.task.updated_at, |e| e.at)
}

/// When `detail`'s current review round started: the newest `task_updated` event moving to
/// `review` that was NOT a dispatcher `blocked -> review` resume (matching
/// [`invalidates_review_pass`]), else `task.updated_at`.
pub(crate) fn review_round_started_at(detail: &TaskDetail) -> Timestamp {
    detail
        .history
        .iter()
        .rev()
        .find(|e| {
            e.event_type == EventType::TaskUpdated
                && e.payload["to"] == "review"
                && invalidates_review_pass(e)
        })
        .map_or(detail.task.updated_at, |e| e.at)
}

/// Whether `now` is still inside the bounded [`REVIEW_PR_WAIT`] window after `parked_at`.
/// Allows up to 5 minutes of forward server-clock skew without starving wildly future times.
pub(crate) fn within_pr_wait(parked_at: Timestamp, now: Timestamp) -> bool {
    let elapsed = now - parked_at;
    elapsed >= -TimeDelta::minutes(5) && elapsed < REVIEW_PR_WAIT
}

/// Anchor timestamp for the bounded pending-CI pre-review wait window: when `detail`'s task
/// last entered `review`, extended once if the dispatcher updated a behind PR branch after
/// parking (capped at `parked_at + cap` so repeated base-branch moves never deadlock).
pub(crate) fn review_ci_wait_anchor(detail: &TaskDetail, cap: TimeDelta) -> Timestamp {
    let parked_at = parked_in_review_at(detail);
    if cap <= TimeDelta::zero() {
        return parked_at;
    }
    let latest_branch_update = detail
        .history
        .iter()
        .rev()
        .find(|e| {
            matches!(
                e.event_type,
                EventType::RunCancelled | EventType::RunUpdated
            ) && e.at >= parked_at
                && e.payload["reason"]
                    .as_str()
                    .is_some_and(|r| r.contains(REVIEW_BRANCH_UPDATED_REASON_PREFIX))
        })
        .map(|e| e.at);
    match latest_branch_update {
        Some(updated_at) => updated_at.min(parked_at + cap),
        None => parked_at,
    }
}

/// Whether `now` is still inside the bounded `cap` wait window after `anchor`.
/// Returns `false` when `cap <= 0`. Allows up to 5 minutes of forward server-clock skew.
pub(crate) fn within_ci_wait(anchor: Timestamp, now: Timestamp, cap: TimeDelta) -> bool {
    if cap <= TimeDelta::zero() {
        return false;
    }
    let elapsed = now - anchor;
    elapsed >= -TimeDelta::minutes(5) && elapsed < cap
}

/// The checks a pass note records, one `check: <command> => <exit code>` line each.
pub(crate) fn passed_checks(pass: &str) -> Vec<NewEvidence> {
    pass.lines()
        .filter_map(|line| {
            let (command, code) = tagged(line, "check")?.rsplit_once("=>")?;
            let code = code.trim().trim_start_matches("exit").trim();
            Some(NewEvidence {
                kind: EvidenceKind::Check,
                value: command.trim().trim_matches('`').to_owned(),
                exit_code: Some(code.parse().ok()?),
            })
        })
        .filter(|check| !check.value.is_empty())
        .collect()
}

/// The judge's summary for the user: its pass note without the verdict, the check lines
/// and the pull request line.
pub(crate) fn passed_summary(pass: &str) -> String {
    let body = after_review(pass).unwrap_or(pass);
    let body = if body.to_lowercase().starts_with("pass") {
        &body["pass".len()..]
    } else {
        body
    };
    let lines: Vec<&str> = body
        .lines()
        .filter(|l| {
            tagged(l, "check").is_none()
                && tagged(l, "pr").is_none()
                && tagged_head(l).is_none()
                && tagged_after_merge(l).is_none()
        })
        .collect();
    let text = lines.join("\n");
    let text = text
        .trim()
        .trim_start_matches(['.', ':', ',', ';', '-', '—'])
        .trim();
    if text.is_empty() {
        return "The review passed.".to_owned();
    }
    if text.chars().count() <= SUMMARY_CHARS_MAX {
        return text.to_owned();
    }
    let mut cut: String = text.chars().take(SUMMARY_CHARS_MAX - 1).collect();
    cut.push('…');
    cut
}

fn retry_key(kind: JudgeKind, task: &TaskId) -> String {
    format!("{}:{task}", brief_kind(kind).as_str())
}

fn after_merge_retry_key(task: &TaskId) -> String {
    format!("after-merge:{task}")
}

fn goal_key(slug: &BoardSlug) -> String {
    format!("goal:{slug}")
}

fn brief_kind(kind: JudgeKind) -> crate::brief::JudgeKind {
    match kind {
        JudgeKind::Review => crate::brief::JudgeKind::Review,
        JudgeKind::Verdict => crate::brief::JudgeKind::Verdict,
        JudgeKind::Goal => crate::brief::JudgeKind::Goal,
        JudgeKind::Triage => crate::brief::JudgeKind::Triage,
    }
}

impl Daemon {
    /// Follows the judges started on `board`, closes its reviewed tasks, and starts the
    /// judges it needs. `in_progress` is how many tasks hold a slot. With
    /// [`Judging::Verdicts`] it follows the judges, starts verdict judges, and reads and
    /// changes nothing else of the board.
    pub(super) async fn judge_and_close(
        &mut self,
        board: &Board,
        agent: &AgentId,
        judging: Judging,
        in_progress: usize,
        now: Timestamp,
    ) -> Result<()> {
        let slug = &board.slug;
        let all = judging == Judging::All;
        let (repo_key, project) = self.host_project(board)?;
        let client = self.client().with_agent(Some(agent.clone()));
        self.settle_judge_starts(board, &client, &project, now)
            .await;
        let listed = client
            .judges(slug)
            .await
            .context("listing the board's judges")?;
        self.end_judges(slug, &client, &listed, now).await;
        // Off autopilot no lease gives the board to one device: the home device whose
        // verdict judge is at work has its proposals, and the server refuses another's.
        if !all && listed.iter().any(|j| j.registered_by != *agent) {
            return self.save();
        }
        self.state
            .judge_retry
            .retain(|_, retry| retry.hold_until_changed || retry.until > now);
        let at_work = AtWork::of(&listed, &self.state.judges, slug);
        let mut wants = Vec::new();

        let in_review: Vec<Task> = if all {
            client
                .tasks(&TaskQuery {
                    board: Some(slug.clone()),
                    status: Some(TaskStatus::Review),
                    limit: Some(board_proto::TASKS_LIMIT_MAX),
                    ..TaskQuery::default()
                })
                .await
                .context("listing the tasks in review")?
                .into_iter()
                .filter(|t| t.status == TaskStatus::Review)
                .collect()
        } else {
            Vec::new()
        };
        self.state
            .merges
            .retain(|task, _| task.board() != *slug || in_review.iter().any(|t| t.id == *task));
        let mut review_lease_repos: BTreeMap<TaskId, Vec<String>> = BTreeMap::new();
        for task in &in_review {
            if at_work.judges(JudgeKind::Review, &task.id) {
                continue;
            }
            let detail = match client.task(&task.id).await {
                Ok(detail) => detail,
                Err(err) => {
                    tracing::warn!("reading {} in review: {err:#}", task.id);
                    continue;
                }
            };
            let lease_repos = board_proto::lease_repos_from_history(&detail.history);
            review_lease_repos.insert(task.id.clone(), lease_repos.clone());
            match reviewed(&detail, agent) {
                Reviewed::Passed(pass) => {
                    let task_project = match self.host_project_for_run_with_leases(
                        board,
                        Some(&detail.task),
                        &lease_repos,
                    ) {
                        Ok((_, p)) => p,
                        Err(missing) => {
                            let detail_msg = missing.detail().to_owned();
                            self.record_drop(
                                "review_close_missing_project",
                                Some(slug),
                                Some(&task.id),
                                Some(agent),
                                &detail_msg,
                                serde_json::json!({
                                    "task": task.id,
                                    "error": detail_msg,
                                }),
                                now,
                            );
                            tracing::warn!(
                                "{slug}: skipping close_reviewed for {}: {detail_msg}",
                                task.id
                            );
                            continue;
                        }
                    };
                    let running_reviews = at_work.running_tasks(JudgeKind::Review);
                    match self
                        .close_reviewed(
                            board,
                            agent,
                            &client,
                            &task_project,
                            &detail,
                            pass,
                            &running_reviews,
                            now,
                        )
                        .await
                    {
                        Ok(Some(handoff)) => {
                            if !self.judge_waits(&after_merge_retry_key(&task.id), task) {
                                wants.push(Want {
                                    kind: JudgeKind::Review,
                                    expedited: task.expedited,
                                    tasks: vec![task.id.clone()],
                                    title: format!("after-merge {} {}", task.id, task.title),
                                    since: task.updated_at,
                                    target_repo: None,
                                    review: Some(ReviewWant {
                                        mode: ReviewMode::AfterMerge {
                                            pr: handoff.pr,
                                            base_ref: handoff.base_ref,
                                            merge_commit: handoff.merge_commit,
                                        },
                                    }),
                                });
                            }
                        }
                        Ok(None) => {}
                        Err(err) => {
                            tracing::warn!("closing {}: {err:#}", task.id);
                        }
                    }
                }
                Reviewed::NeedsAfterMerge(pass) => {
                    if board.deploy_mode == board_proto::DeployMode::Manual {
                        let task_project = match self.host_project_for_run_with_leases(
                            board,
                            Some(&detail.task),
                            &lease_repos,
                        ) {
                            Ok((_, p)) => p,
                            Err(missing) => {
                                let detail_msg = missing.detail().to_owned();
                                self.record_drop(
                                    "review_close_missing_project",
                                    Some(slug),
                                    Some(&task.id),
                                    Some(agent),
                                    &detail_msg,
                                    serde_json::json!({
                                        "task": task.id,
                                        "error": detail_msg,
                                    }),
                                    now,
                                );
                                tracing::warn!(
                                    "{slug}: skipping close_reviewed for {}: {detail_msg}",
                                    task.id
                                );
                                continue;
                            }
                        };
                        let running_reviews = at_work.running_tasks(JudgeKind::Review);
                        if let Err(err) = self
                            .close_reviewed(
                                board,
                                agent,
                                &client,
                                &task_project,
                                &detail,
                                pass,
                                &running_reviews,
                                now,
                            )
                            .await
                        {
                            tracing::warn!("closing {}: {err:#}", task.id);
                        }
                        continue;
                    }
                    if self.judge_waits(&after_merge_retry_key(&task.id), task) {
                        continue;
                    }
                    let info = after_merge_ready_info(&detail, pass.id);
                    let pr =
                        info.as_ref().and_then(|i| i.pr_url.clone()).or_else(|| {
                            match passed_pr(&detail, pass, &board.repos) {
                                PassedPr::Url(url) => Some(url),
                                _ => None,
                            }
                        });
                    wants.push(Want {
                        kind: JudgeKind::Review,
                        expedited: task.expedited,
                        tasks: vec![task.id.clone()],
                        title: format!("after-merge {} {}", task.id, task.title),
                        since: task.updated_at,
                        target_repo: None,
                        review: Some(ReviewWant {
                            mode: ReviewMode::AfterMerge {
                                pr,
                                base_ref: info.as_ref().and_then(|i| i.base_ref.clone()),
                                merge_commit: info.as_ref().and_then(|i| i.merge_commit.clone()),
                            },
                        }),
                    });
                }
                Reviewed::Withdrawn => {
                    if let Err(err) = client.task_action(&task.id, "release").await {
                        tracing::warn!("setting {} open: {err:#}", task.id);
                    }
                }
                Reviewed::Waits => {
                    if self.judge_waits(&retry_key(JudgeKind::Review, &task.id), task) {
                        continue;
                    }
                    let no_code = noted_pr_none(&detail, &board.repos);
                    let pr_candidates = if no_code {
                        Vec::new()
                    } else {
                        noted_pr_candidates(&detail, &board.repos)
                    };
                    let worker_branch = if !no_code {
                        match noted_worker_branch(&detail) {
                            Some(branch) => branch,
                            None => match self.state.workers.get(&task.id) {
                                Some(worker) => worker.branch.clone(),
                                None => Some(crate::worktree::worker_branch(&task.id)),
                            },
                        }
                    } else {
                        None
                    };
                    wants.push(Want {
                        kind: JudgeKind::Review,
                        expedited: task.expedited,
                        tasks: vec![task.id.clone()],
                        title: format!("review {} {}", task.id, task.title),
                        since: task.updated_at,
                        target_repo: None,
                        review: Some(ReviewWant {
                            mode: ReviewMode::PreMerge {
                                pr_candidates,
                                no_code,
                                worker_branch,
                                parked_at: parked_in_review_at(&detail),
                                skip_pr_wait: has_rereview_void_since(
                                    &detail,
                                    review_round_started_at(&detail),
                                ),
                            },
                        }),
                    });
                }
            }
        }

        // Neither list needs the other, so both are read at once. A failure of the first is
        // the one reported, as when they were read in turn.
        let proposals = TaskQuery {
            board: Some(slug.clone()),
            proposal: Some(true),
            limit: Some(board_proto::TASKS_LIMIT_MAX),
            ..TaskQuery::default()
        };
        let ready = TaskQuery {
            board: Some(slug.clone()),
            ready: Some(true),
            proposal: Some(false),
            limit: Some(board_proto::TASKS_LIMIT_MAX),
            ..TaskQuery::default()
        };
        // The ready tasks serve the triage and the goal review alone.
        let ready = async {
            if all {
                client.tasks(&ready).await
            } else {
                Ok(Vec::new())
            }
        };
        let (proposals, ready) = tokio::join!(client.tasks(&proposals), ready);
        let proposals = proposals.context("listing the pending proposals")?;
        let ready = ready.context("listing the ready tasks")?;
        self.refresh_verdict_holds(slug, &proposals, &client).await;
        let pending_proposals: Vec<&Task> = proposals.iter().filter(|t| is_proposal(t)).collect();
        let mut verdict_lease_repos: BTreeMap<TaskId, Vec<String>> = BTreeMap::new();
        if board.repos.len() > 1 {
            let need_leases: Vec<&TaskId> = pending_proposals
                .iter()
                .filter(|p| p.repo.is_none())
                .map(|p| &p.id)
                .collect();
            let details = join_all(need_leases.iter().map(|tid| client.task(tid))).await;
            for (tid, res) in need_leases.into_iter().zip(details) {
                match res {
                    Ok(detail) => {
                        let repos = board_proto::lease_repos_from_history(&detail.history);
                        if !repos.is_empty() {
                            verdict_lease_repos.insert(tid.clone(), repos);
                        }
                    }
                    Err(err) => {
                        tracing::warn!("reading proposal {tid} lease history: {err:#}");
                    }
                }
            }
        }
        let mut by_parent_repo: BTreeMap<(Option<TaskId>, Option<String>), Vec<&Task>> =
            BTreeMap::new();
        for proposal in pending_proposals {
            let repo_bucket = if board.repos.len() > 1 {
                let lease_repos = verdict_lease_repos
                    .get(&proposal.id)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                board_proto::resolve_task_repo(
                    proposal.repo.as_deref(),
                    &board.repos,
                    &proposal.title,
                    &proposal.body,
                    &proposal.acceptance,
                    lease_repos,
                )
                .map(std::borrow::Cow::into_owned)
            } else {
                None
            };
            by_parent_repo
                .entry((proposal.parent.clone(), repo_bucket))
                .or_default()
                .push(proposal);
        }
        for ((parent, repo_bucket), group) in by_parent_repo {
            // One judge per (parent task, effective target repo) at a time.
            if group
                .iter()
                .any(|t| at_work.judges(JudgeKind::Verdict, &t.id))
            {
                continue;
            }
            let under = parent.map_or_else(|| "no parent".to_owned(), |p| format!("under {p}"));
            let (mut exp_group, mut norm_group): (Vec<&Task>, Vec<&Task>) =
                group.into_iter().partition(|t| t.expedited);
            exp_group.sort_by_key(|t| t.created_at);
            norm_group.sort_by_key(|t| t.created_at);
            for (is_expedited, sub) in [(true, exp_group), (false, norm_group)] {
                let batch: Vec<&Task> = sub
                    .into_iter()
                    .filter(|t| !self.judge_waits(&retry_key(JudgeKind::Verdict, &t.id), t))
                    .take(JUDGE_TASKS_AT_ONCE)
                    .collect();
                let Some(first) = batch.first() else {
                    continue;
                };
                wants.push(Want {
                    kind: JudgeKind::Verdict,
                    expedited: is_expedited,
                    title: format!("verdict {} ({under})", first.id),
                    since: first.created_at,
                    tasks: batch.iter().map(|t| t.id.clone()).collect(),
                    target_repo: repo_bucket.clone(),
                    review: None,
                });
                break;
            }
        }

        if all && self.triages(slug) {
            let mut items: Vec<&Task> = ready
                .iter()
                .filter(|t| t.ready && t.feedback.is_some())
                .filter(|t| !at_work.judges(JudgeKind::Triage, &t.id))
                .collect();
            items.sort_by_key(|t| t.created_at);
            items.retain(|t| !self.judge_waits(&retry_key(JudgeKind::Triage, &t.id), t));
            let (exp_items, norm_items): (Vec<&Task>, Vec<&Task>) =
                items.into_iter().partition(|t| t.expedited);
            for item in exp_items {
                wants.push(Want {
                    kind: JudgeKind::Triage,
                    expedited: true,
                    title: format!("triage {}", item.id),
                    since: item.created_at,
                    tasks: vec![item.id.clone()],
                    target_repo: None,
                    review: None,
                });
            }
            for batch in norm_items.chunks(JUDGE_TASKS_AT_ONCE) {
                wants.push(Want {
                    kind: JudgeKind::Triage,
                    expedited: false,
                    title: format!("triage {}", batch[0].id),
                    since: batch[0].created_at,
                    tasks: batch.iter().map(|t| t.id.clone()).collect(),
                    target_repo: None,
                    review: None,
                });
            }
        }

        // The goal review comes last: once a task was finished and the board is at rest.
        let work_left = ready
            .iter()
            .any(|t| t.ready && t.auto && t.feedback.is_none());
        if all
            && !board.goal.trim().is_empty()
            && let Some(last_done) = self.state.goal_due.get(slug)
            && in_progress == 0
            && !work_left
            && in_review.is_empty()
            && wants.is_empty()
            && at_work.count == 0
            && !self.state.judge_retry.contains_key(&goal_key(slug))
        {
            wants.push(Want {
                kind: JudgeKind::Goal,
                expedited: false,
                tasks: last_done.iter().cloned().collect(),
                title: format!("goal review {slug}"),
                since: now,
                target_repo: None,
                review: None,
            });
        }

        // The board asks again below if it still wants one of the device's slots.
        let mut waited = self.turns(judging).take(slug);
        // Hard usage limits (usage_stop_at or weekly hard reserve) hold every judge; the
        // soft daily pace limit (0) holds verdict/triage/goal judges while letting review
        // judges finish already-completed work (ask #203 / agent-board-618).
        if self.usage_holds_hard(slug, now) {
            self.hold_ended("usage_hold", &format!("judge {slug}"));
            let hold_key = format!("usage_hold judge_hard {slug}");
            if !self.state.holds.contains_key(&hold_key) {
                self.record_drop(
                    "usage_hold",
                    Some(slug),
                    None,
                    Some(agent),
                    &format!(
                        "usage hard limit holds judge dispatch on {slug} (usage_stop_at={})",
                        board.usage_stop_at
                    ),
                    serde_json::json!({
                        "kind": "judge_hard",
                        "board": slug,
                        "usage_stop_at": board.usage_stop_at,
                    }),
                    now,
                );
                self.state.holds.insert(hold_key, now);
            }
            return self.save_at(now);
        }
        self.hold_ended("usage_hold", &format!("judge_hard {slug}"));
        if self.usage_holds(slug, now) {
            let before = wants.len();
            wants.retain(|w| {
                w.kind == JudgeKind::Review
                    || (all
                        && w.expedited
                        && matches!(w.kind, JudgeKind::Triage | JudgeKind::Verdict))
            });
            let held_non_review = wants.len() < before;
            if held_non_review {
                let hold_key = format!("usage_hold judge {slug}");
                if !self.state.holds.contains_key(&hold_key) {
                    self.record_drop(
                        "usage_hold",
                        Some(slug),
                        None,
                        Some(agent),
                        &format!(
                            "usage pace holds non-review judge dispatch on {slug} (usage_stop_at={})",
                            board.usage_stop_at
                        ),
                        serde_json::json!({
                            "kind": "judge",
                            "board": slug,
                            "usage_stop_at": board.usage_stop_at,
                            "soft_pace_only": true,
                        }),
                        now,
                    );
                    self.state.holds.insert(hold_key, now);
                }
            }
            if wants.is_empty() {
                return self.save_at(now);
            }
        } else {
            self.hold_ended("usage_hold", &format!("judge {slug}"));
        }
        wants.sort_by_key(|w| (!w.expedited, w.since));
        let free = JUDGES_AT_ONCE.saturating_sub(at_work.count);
        if wants.len() > free {
            tracing::debug!(
                "{slug}: {} judgments wait for one of the {JUDGES_AT_ONCE} judges at once",
                wants.len() - free
            );
        }
        // A start that fails leaves its slot to the next judgment that waits.
        let mut started = 0;
        for want in wants {
            if started == free {
                break;
            }
            // The device's limit holds across boards, and the board that waited longest
            // for a slot gets the next one.
            self.read_running().await;
            self.sync_resource_ledger(now);
            let flat_limit = self.daemon_run_limit();
            let verdicts = self.home_verdict_runs();
            let capped = !all && verdicts >= HOME_VERDICTS_AT_ONCE;
            let needed_units = device::cost_units_for_judge(want.kind);
            let weighted_mode = self.ctx.config.weight_units.is_some();
            let weighted_held = self.weighted_full(needed_units);
            let flat_held = !weighted_mode && self.runs() >= flat_limit;
            let full = self.load_unknown().is_some() || flat_held || weighted_held;
            if capped || full || self.turns(judging).another_first(slug, waited) {
                // The limit that holds it, and that limit's numbers. Off autopilot, a
                // board that waits its turn while the device has a free run waits for
                // the boards that this cap held before it.
                let (limit, of, cause) = if capped || (!all && !full) {
                    let cause = format!(
                        "{verdicts} verdict judges run on the boards that are not on autopilot"
                    );
                    let of = "verdict judges at once of the boards that are not on autopilot";
                    (HOME_VERDICTS_AT_ONCE, of, cause)
                } else if weighted_mode || (!flat_held && weighted_held) {
                    let (max_units, cause) = self.weighted_load(needed_units);
                    (max_units, "weight units of this device", cause)
                } else {
                    (flat_limit, "runs of this device", self.load())
                };
                if self.turns(judging).wait(slug, waited, now) {
                    tracing::info!(
                        "{slug}: `{}` waits for one of the {limit} {of}; {cause}",
                        want.title
                    );
                }
                // A held judge gets no note, since a note on an owned task wakes its
                // owner: the device's trail file is its record.
                self.record_hold("judge", slug, &want.title, limit, &cause, now);
                break;
            }
            let names = want.title.clone();
            let (judge_repo_key, judge_project) =
                if matches!(want.kind, JudgeKind::Review | JudgeKind::Verdict)
                    && let Some(tid) = want.tasks.first()
                {
                    let (target_task, lease_repos, kind_name) = match want.kind {
                        JudgeKind::Review => (
                            in_review.iter().find(|t| t.id == *tid),
                            review_lease_repos
                                .get(tid)
                                .map(Vec::as_slice)
                                .unwrap_or(&[]),
                            "review",
                        ),
                        JudgeKind::Verdict => (
                            proposals.iter().find(|t| t.id == *tid),
                            verdict_lease_repos
                                .get(tid)
                                .map(Vec::as_slice)
                                .unwrap_or(&[]),
                            "verdict",
                        ),
                        _ => unreachable!(),
                    };
                    match self.host_project_for_run_target(
                        board,
                        want.target_repo.as_deref(),
                        target_task,
                        lease_repos,
                    ) {
                        Ok(found) => found,
                        Err(missing) => {
                            let detail_msg = missing.detail().to_owned();
                            self.record_drop(
                                "judge_missing_project",
                                Some(slug),
                                Some(tid),
                                Some(agent),
                                &detail_msg,
                                serde_json::json!({
                                    "kind": kind_name,
                                    "task": tid,
                                    "title": names,
                                    "error": detail_msg,
                                }),
                                now,
                            );
                            tracing::warn!(
                                "{slug}: skipping {kind_name} judge `{names}`: {detail_msg}"
                            );
                            continue;
                        }
                    }
                } else {
                    (repo_key.clone(), project.clone())
                };
            match self
                .start_judge(
                    board,
                    &client,
                    judge_repo_key.as_deref(),
                    &judge_project,
                    want,
                    now,
                )
                .await
            {
                Ok(StartOutcome::Started) => {
                    self.hold_ended("judge", &names);
                    self.hold_ended("review_wait", &names);
                    started += 1;
                    // Served: a further judge of this board waits behind the others.
                    waited = None;
                }
                Ok(StartOutcome::Waited) => {}
                Ok(StartOutcome::Bounced) => {
                    self.hold_ended("judge", &names);
                    self.hold_ended("review_wait", &names);
                }
                Err(err) => {
                    self.hold_ended("judge", &names);
                    self.hold_ended("review_wait", &names);
                    tracing::warn!("starting the judge `{names}`: {err:#}");
                    if let Some(refusal) = crate::worktree::privacy_refusal(&err) {
                        let repo_keys =
                            super::repo_keys_for_run(judge_repo_key.as_deref(), board, None);
                        self.record_tcc_repo_backoff(
                            &board.slug,
                            None,
                            None,
                            &repo_keys,
                            &judge_project,
                            &refusal.detail,
                            now,
                        );
                        if judging == Judging::All {
                            self.release(&board.slug).await;
                            self.dispatch_renewed.remove(&board.slug);
                        }
                        break;
                    }
                }
            }
        }
        self.save()
    }

    /// The queue of the boards that wait for a judge's slot: the boards off autopilot
    /// have their own.
    fn turns(&mut self, judging: Judging) -> &mut device::Turns {
        match judging {
            Judging::All => &mut self.judge_turns,
            Judging::Verdicts => &mut self.verdict_turns,
        }
    }

    /// Whether `task` still waits out the retry of `key`: its judge ended less than
    /// [`JUDGE_RETRY`] ago and the task has not changed since (or, for a held verdict
    /// proposal, until the proposal or a blocker changes).
    fn judge_waits(&self, key: &str, task: &Task) -> bool {
        self.state.judge_retry.get(key).is_some_and(|retry| {
            retry.updated_at.is_none_or(|at| at == task.updated_at)
                && (!retry.hold_until_changed || retry.blockers == task.blockers)
        })
    }

    /// Re-evaluates persistent verdict holds on `slug` against the current pending proposal
    /// list, releasing any proposal that changed (body/fields, blockers, new note, or an
    /// undone blocker becoming done/dropped) and pruning holds for proposals no longer pending.
    async fn refresh_verdict_holds(
        &mut self,
        slug: &BoardSlug,
        proposals: &[Task],
        client: &Client,
    ) {
        let pending_ids: HashSet<&TaskId> = proposals
            .iter()
            .filter(|t| is_proposal(t))
            .map(|t| &t.id)
            .collect();
        self.state.judge_retry.retain(|key, retry| {
            if !retry.hold_until_changed {
                return true;
            }
            let Some(raw) = key.strip_prefix("verdict:") else {
                return true;
            };
            let Ok(tid) = raw.parse::<TaskId>() else {
                return true;
            };
            if tid.board() != *slug {
                return true;
            }
            pending_ids.contains(&tid)
        });

        let mut to_clear: Vec<String> = Vec::new();
        for proposal in proposals.iter().filter(|t| is_proposal(t)) {
            let key = retry_key(JudgeKind::Verdict, &proposal.id);
            let Some(retry) = self.state.judge_retry.get(&key).cloned() else {
                continue;
            };
            if !retry.hold_until_changed {
                continue;
            }
            if retry.updated_at.is_some_and(|at| at != proposal.updated_at)
                || retry.blockers != proposal.blockers
            {
                to_clear.push(key);
                continue;
            }
            if let Ok(detail) = client.task(&proposal.id).await {
                let newest_note = detail.notes.iter().map(|n| n.id).max();
                if newest_note > retry.last_note_id
                    || retry
                        .updated_at
                        .is_some_and(|at| at != detail.task.updated_at)
                    || retry.blockers != detail.task.blockers
                {
                    to_clear.push(key);
                    continue;
                }
            }
            if !retry.undone_blockers.is_empty() {
                let reads = join_all(retry.undone_blockers.iter().map(|b| client.task(b))).await;
                if reads.into_iter().any(|res| {
                    res.is_ok_and(|bd| {
                        matches!(bd.task.status, TaskStatus::Done | TaskStatus::Dropped)
                    })
                }) {
                    to_clear.push(key);
                }
            }
        }
        for key in to_clear {
            self.state.judge_retry.remove(&key);
        }
    }

    fn put_run(&mut self, run: &JudgeRun) {
        match self.state.judges.iter_mut().find(|r| r.same(run)) {
            Some(known) => *known = run.clone(),
            None => self.state.judges.push(run.clone()),
        }
    }

    /// Forgets `run`, cleans up its daemon-managed worktree when any, and keeps its tasks
    /// from another judge of its kind for `wait` unless they change. For a verdict judge
    /// that leaves a proposal pending without advancing a two-judge verdict, holds past
    /// `wait` until the proposal or a blocker changes (recording a dispatcher note when the
    /// judge left none, per the Trail Rule).
    async fn end_run(&mut self, run: &JudgeRun, client: &Client, now: Timestamp, wait: TimeDelta) {
        self.state.judges.retain(|r| !r.same(run));
        if let Some(run_id) = run.run_id.as_deref() {
            let _ = self
                .db
                .update_local_run_state(run_id, LocalRunState::Finished, None, now);
        } else if let Some(thread) = run.thread.as_deref() {
            let _ = self
                .db
                .finish_local_run_by_session(thread, LocalRunState::Finished, now);
        }
        self.sync_resource_ledger(now);
        if let Some(wt_id) = run.worktree_id.as_deref() {
            if run.kind == JudgeKind::Review {
                let source_run_id = run.run_id.as_deref().unwrap_or(wt_id);
                self.stash_build_cache_before_cleanup(
                    wt_id,
                    &run.tasks,
                    run.kind_name(),
                    source_run_id,
                    now,
                )
                .await;
            }
            self.cleanup_worktree(wt_id, now).await;
        }
        let until = now + wait;
        if run.kind == JudgeKind::Goal || run.tasks.is_empty() {
            let retry = JudgeRetry::timed(until, None);
            self.state.judge_retry.insert(goal_key(&run.board), retry);
            return;
        }
        let run_agent = run.agent_id.clone().or_else(|| {
            let runner_kind = run.runner.as_deref().unwrap_or("t3");
            run.thread
                .as_deref()
                .and_then(|t| RunHandle::new(runner_kind, t).resolve_agent_id().ok())
        });
        // At most [`JUDGE_TASKS_AT_ONCE`] tasks, each read apart from the others.
        let reads = futures_util::future::join_all(run.tasks.iter().map(|t| client.task(t))).await;
        for (task, read) in run.tasks.iter().zip(reads) {
            let retry = match read {
                Ok(detail) => {
                    if run.kind == JudgeKind::Verdict
                        && is_proposal(&detail.task)
                        && !legacy_verdict_needs_another_judge(
                            &detail,
                            run.started_at,
                            run_agent.as_ref(),
                        )
                    {
                        let judge_left_note = detail.notes.iter().any(|n| {
                            n.at >= run.started_at
                                && run_agent.as_ref().is_none_or(|a| *a == n.agent)
                        });
                        let mut last_note_id = detail.notes.iter().map(|n| n.id).max();
                        let mut hold = true;
                        if !judge_left_note {
                            if let Some(agent) = client.agent() {
                                let text = format!(
                                    "note: holding verdict judges for {task}: verdict judge ended \
                                     at {} leaving this proposal pending with no judge note; \
                                     waiting for a change to the proposal or a blocker",
                                    now.format("%Y-%m-%d %H:%MZ")
                                );
                                match client
                                    .add_note(
                                        task,
                                        &board_proto::AddNote {
                                            agent: agent.clone(),
                                            kind: NoteKind::Note,
                                            text,
                                        },
                                    )
                                    .await
                                {
                                    Ok(note) => {
                                        last_note_id = Some(note.id);
                                    }
                                    Err(err) => {
                                        tracing::warn!(
                                            "noting verdict hold on {task}: {err:#}; falling back to timed retry"
                                        );
                                        hold = false;
                                    }
                                }
                            } else {
                                hold = false;
                            }
                        }
                        if hold {
                            let blocker_reads =
                                join_all(detail.task.blockers.iter().map(|b| client.task(b))).await;
                            let mut undone_blockers = Vec::new();
                            for (blocker_id, b_read) in
                                detail.task.blockers.iter().zip(blocker_reads)
                            {
                                let is_terminal = b_read.is_ok_and(|bd| {
                                    matches!(bd.task.status, TaskStatus::Done | TaskStatus::Dropped)
                                });
                                if !is_terminal {
                                    undone_blockers.push(blocker_id.clone());
                                }
                            }
                            JudgeRetry {
                                until,
                                updated_at: Some(detail.task.updated_at),
                                hold_until_changed: true,
                                last_note_id,
                                blockers: detail.task.blockers.clone(),
                                undone_blockers,
                            }
                        } else {
                            JudgeRetry::timed(until, Some(detail.task.updated_at))
                        }
                    } else {
                        JudgeRetry::timed(until, Some(detail.task.updated_at))
                    }
                }
                Err(err) => {
                    tracing::debug!("reading {task} after its judge: {err:#}");
                    JudgeRetry::timed(until, None)
                }
            };
            self.state
                .judge_retry
                .insert(run.run_retry_key(task), retry);
        }
    }

    /// Finishes the starts on `board` that did not: finds the thread of one that did not
    /// record it, registers a judge the server does not have, and notes a review judge's
    /// thread on its task.
    async fn settle_judge_starts(
        &mut self,
        board: &Board,
        client: &Client,
        project: &Path,
        now: Timestamp,
    ) {
        let unsettled: Vec<JudgeRun> = self
            .state
            .judges
            .iter()
            .filter(|r| r.board == board.slug)
            .filter(|r| !r.registered || (r.kind == JudgeKind::Review && !r.noted))
            .cloned()
            .collect();
        for mut run in unsettled {
            if run.thread.is_none() {
                match self.find_judge_thread(board, project, &run).await {
                    Ok(Some(thread)) => {
                        if let Some(run_id) = run.run_id.as_deref() {
                            let _ = self.db.update_local_run_state(
                                run_id,
                                LocalRunState::Running,
                                Some(&thread),
                                now,
                            );
                        }
                        run.thread = Some(thread);
                    }
                    // No judge ran: the start is tried again soon.
                    Ok(None) => {
                        self.end_run(&run, client, now, JUDGE_START_RETRY).await;
                        continue;
                    }
                    Err(err) => {
                        tracing::warn!("{} judge of {}: {err:#}", run.kind_name(), run.names());
                        continue;
                    }
                }
            }
            if let Err(err) = self.register_run(client, &mut run).await {
                tracing::warn!(
                    "registering the {} judge of {}: {err:#}",
                    run.kind_name(),
                    run.names()
                );
                if now - run.started_at >= JUDGE_REGISTER_WAIT {
                    self.end_run(&run, client, now, JUDGE_RETRY).await;
                    continue;
                }
            }
            self.put_run(&run);
        }
    }

    /// The thread of a judge start that did not record it, as for a worker: the newest
    /// thread with its title created since, briefed when its message never reached it.
    async fn find_judge_thread(
        &self,
        board: &Board,
        project: &Path,
        run: &JudgeRun,
    ) -> Result<Option<String>> {
        let Some(host) = self.interactive_host.as_ref() else {
            return Ok(None);
        };
        if run.runner.as_deref().unwrap_or("t3") != host.kind() {
            return Ok(None);
        }
        let found = host
            .sessions_titled(project, &run.title)
            .await
            .context("looking for the thread of an unfinished judge start")?
            .into_iter()
            .filter(|t| t.created_at >= run.started_at && thread_agent(&t.id).is_ok())
            .max_by_key(|t| t.created_at);
        let Some(found) = found else {
            tracing::warn!(
                "the start of the {} judge of {} at {} made no thread",
                run.kind_name(),
                run.names(),
                run.started_at
            );
            return Ok(None);
        };
        if !found.ran {
            let working_branch = (run.run_brief_kind() == crate::brief::JudgeKind::Verdict)
                .then(|| {
                    crate::brief::resolve_working_branch(
                        &self.ctx.config,
                        &board.slug,
                        &board.repos,
                        None,
                        project,
                    )
                })
                .flatten();
            let mut brief = crate::brief::judge_brief_for_branch(
                run.run_brief_kind(),
                &board.slug,
                &run.tasks,
                run.worktree_note.as_deref(),
                working_branch.as_deref(),
                true,
            );
            if run.run_brief_kind() == crate::brief::JudgeKind::Review {
                crate::brief::append_review_deploy_mode_assignment(&mut brief, board.deploy_mode);
                crate::brief::append_review_board_repos_assignment(&mut brief, &board.repos);
            }
            crate::brief::append_judge_board_deploy_rules(
                &mut brief,
                self.ctx
                    .config
                    .judge_board_deploy_rules(&board.slug, &board.repos, run.run_brief_kind())
                    .as_deref(),
            );
            let sent = if self.runner.kind() == host.kind() {
                self.runner
                    .send(
                        &RunHandle::new(host.kind(), &found.id),
                        &SteerMessage::new(&brief),
                    )
                    .await
            } else {
                host.send(&found.id, &brief, SendMode::Queue).await
            };
            if let Err(err) = sent {
                tracing::warn!(
                    "briefing judge thread {} left by an earlier start: {err:#}; archive it in {}",
                    found.id,
                    host.kind()
                );
                return Ok(None);
            }
        }
        Ok(Some(found.id))
    }

    /// Registers the judge of `run` with the server, then notes a review judge's thread on
    /// its task.
    async fn register_run(&self, client: &Client, run: &mut JudgeRun) -> Result<()> {
        let Some(thread) = run.thread.clone() else {
            return Ok(());
        };
        let runner_kind = run.runner.as_deref().unwrap_or("t3");
        let judge = match &run.agent_id {
            Some(agent_id) => agent_id.clone(),
            None => RunHandle::new(runner_kind, &thread).resolve_agent_id()?,
        };
        if !run.registered {
            client
                .register_judge(
                    &run.board,
                    &RegisterJudge {
                        agent: judge.clone(),
                        kind: run.kind,
                        tasks: run.tasks.clone(),
                    },
                )
                .await?;
            run.registered = true;
        }
        if run.kind == JudgeKind::Review && !run.noted {
            let link = if let Some(host) = self
                .interactive_host
                .as_ref()
                .filter(|h| h.kind() == runner_kind)
            {
                match host.session_link(&thread).await {
                    Ok(Some(link)) => link,
                    _ => format!("thread {thread}"),
                }
            } else {
                format!("{runner_kind} run {thread}")
            };
            let Some(agent) = client.agent() else {
                return Ok(());
            };
            // `reviewed` reads the judge's agent id at the end of this note.
            for task in &run.tasks {
                let text = if run.after_merge {
                    format!("{JUDGE_NOTE} {link} (after-merge) (agent {judge})")
                } else {
                    format!("{JUDGE_NOTE} {link} (agent {judge})")
                };
                match add_note(client, task, agent, NoteKind::Note, text).await {
                    Ok(()) => run.noted = true,
                    Err(err) => tracing::warn!("noting judge thread {thread} on {task}: {err:#}"),
                }
            }
        }
        Ok(())
    }

    /// Ends the runs on `slug` whose judge the server no longer lists as running.
    async fn end_judges(
        &mut self,
        slug: &BoardSlug,
        client: &Client,
        listed: &[Judge],
        now: Timestamp,
    ) {
        let ended: Vec<JudgeRun> = self
            .state
            .judges
            .iter()
            .filter(|r| r.board == *slug && r.registered)
            .filter(|r| {
                let runner_kind = r.runner.as_deref().unwrap_or("t3");
                let judge = r.agent_id.clone().or_else(|| {
                    r.thread
                        .as_deref()
                        .and_then(|t| RunHandle::new(runner_kind, t).resolve_agent_id().ok())
                });
                !listed
                    .iter()
                    .any(|j| j.running && Some(&j.agent) == judge.as_ref())
            })
            .cloned()
            .collect();
        for run in ended {
            tracing::info!(
                "the {} judge of {} on {slug} ended",
                run.kind_name(),
                run.names()
            );
            self.end_run(&run, client, now, JUDGE_RETRY).await;
        }
    }

    /// Prepares the worktree and brief worktree sentence for an after-merge review judge
    /// (shared by both legacy and pull dispatch), logging and surfacing any base-branch
    /// fetch fallback so the judge never silently checks or deploys from the wrong branch.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn prepare_after_merge_worktree(
        &self,
        task: &TaskId,
        project: &Path,
        pr_url: Option<&str>,
        recorded_base: Option<&str>,
        merge_commit: Option<&str>,
        default_base: Option<&str>,
        now: Timestamp,
    ) -> Result<(Option<crate::t3::NewWorktree>, Option<String>)> {
        use crate::worktree::{ReviewBase, ReviewTarget};
        let (pr_base, view_err) = if let Some(url) = pr_url {
            match self.gh.view(project, url).await {
                Ok(view) if !view.base_ref.is_empty() => (Some(view.base_ref), None),
                Ok(_) => (recorded_base.map(ToOwned::to_owned), None),
                Err(err) => (
                    recorded_base.map(ToOwned::to_owned),
                    Some(format!("reading {url}: {err:#}")),
                ),
            }
        } else {
            (recorded_base.map(ToOwned::to_owned), None)
        };
        if pr_base.is_none()
            && let Some(err) = view_err.as_deref()
        {
            tracing::warn!(
                "after-merge review of {task}: {err}; base branch unknown, falling back to default base"
            );
        }
        let target = match pr_base.as_deref() {
            Some(branch) => ReviewTarget::PullRequest(branch),
            None => ReviewTarget::None,
        };
        let prepared =
            crate::worktree::review_worktree_with_base(project, task, target, default_base, now)
                .await
                .context("preparing after-merge review judge worktree")?;
        Ok(match prepared {
            None => (None, None),
            Some(prepared) => {
                let fallback = if prepared.source == ReviewBase::DefaultBase {
                    if let Some(expected) = pr_base.as_deref() {
                        let reason = prepared
                            .fetch_error
                            .as_deref()
                            .unwrap_or("branch could not be fetched from origin");
                        tracing::warn!(
                            "after-merge review of {task}: could not fetch base branch `{expected}` ({reason}); starting from {}",
                            prepared.worktree.base
                        );
                        Some((expected, reason))
                    } else if let Some(err) = view_err.as_deref() {
                        Some(("merged PR base branch", err))
                    } else {
                        prepared
                            .fetch_error
                            .as_deref()
                            .map(|err| (prepared.worktree.base.as_str(), err))
                    }
                } else {
                    None
                };
                let note = crate::brief::after_merge_worktree_note(
                    &prepared.worktree.base,
                    pr_url,
                    merge_commit,
                    fallback,
                );
                (Some(prepared.worktree), Some(note))
            }
        })
    }

    /// Starts a judge thread for `want`: records it before the start, so a start the
    /// daemon does not live to finish is found again, then registers its agent as a judge
    /// of the board. The agent's id is known only once T3 made the thread, so the judge is
    /// registered right after the start, before its session makes its first board call.
    async fn start_judge(
        &mut self,
        board: &Board,
        client: &Client,
        repo_key: Option<&str>,
        project: &Path,
        want: Want,
        now: Timestamp,
    ) -> Result<StartOutcome> {
        let after_merge = matches!(
            want.review.as_ref().map(|r| &r.mode),
            Some(ReviewMode::AfterMerge { .. })
        );
        let want_brief_kind = if want.kind == JudgeKind::Review && after_merge {
            crate::brief::JudgeKind::AfterMerge
        } else {
            brief_kind(want.kind)
        };
        let (worktree, mut worktree_note) = match (want.kind, want.tasks.first(), &want.review) {
            (
                JudgeKind::Review,
                Some(task),
                Some(ReviewWant {
                    mode:
                        ReviewMode::AfterMerge {
                            pr,
                            base_ref,
                            merge_commit,
                        },
                }),
            ) => {
                if let Ok(detail) = client.task(task).await {
                    if let Some(ref wait_dev) = detail.task.wait_for_device {
                        let cause = format!(
                            "{task} is parked waiting for device {wait_dev}; deferring after-merge review"
                        );
                        self.record_hold("review_wait", &board.slug, &want.title, 0, &cause, now);
                        tracing::info!("after-merge review of {task}: {cause}");
                        return Ok(StartOutcome::Waited);
                    }
                    if let Ok(devices) = client.list_devices().await {
                        let device_names: Vec<DeviceName> =
                            devices.iter().map(|d| d.name.clone()).collect();
                        let mut targeted: Vec<DeviceName> = Vec::new();
                        if let StandingReview::Passed(pass) = standing_review(&detail, &[]) {
                            let checks = after_merge_checks(&pass.text);
                            let check_refs: Vec<&str> = checks.iter().map(String::as_str).collect();
                            for dev in
                                board_proto::targeted_devices_in_checks(&check_refs, &device_names)
                            {
                                if !targeted.contains(&dev) {
                                    targeted.push(dev);
                                }
                            }
                        }
                        for req in board.requires.iter().chain(detail.task.requires.iter()) {
                            if let Some(target_name) =
                                req.strip_prefix(board_proto::DEVICE_CAPABILITY_PREFIX)
                                && let Some(dev) = device_names
                                    .iter()
                                    .find(|d| d.as_str().eq_ignore_ascii_case(target_name))
                                && !targeted.contains(dev)
                            {
                                targeted.push(dev.clone());
                            }
                        }
                        let offline: Vec<String> = targeted
                            .iter()
                            .filter_map(|dev| {
                                let status = devices
                                    .iter()
                                    .find(|d| &d.name == dev)
                                    .map_or(DeviceStatus::Offline, |d| d.status);
                                if status != DeviceStatus::Online {
                                    let label = match status {
                                        DeviceStatus::Stale => "stale/asleep",
                                        _ => "offline",
                                    };
                                    Some(format!("{dev} ({label})"))
                                } else {
                                    None
                                }
                            })
                            .collect();
                        if !offline.is_empty() {
                            let cause = format!(
                                "after-merge review of {task} targets offline/asleep device(s): {}",
                                offline.join(", ")
                            );
                            self.record_hold(
                                "review_wait",
                                &board.slug,
                                &want.title,
                                0,
                                &cause,
                                now,
                            );
                            tracing::info!("{cause}");
                            return Ok(StartOutcome::Waited);
                        }
                    }
                }
                let default_base = self.ctx.config.base_branch(&board.slug, repo_key);
                self.prepare_after_merge_worktree(
                    task,
                    project,
                    pr.as_deref(),
                    base_ref.as_deref(),
                    merge_commit.as_deref(),
                    default_base,
                    now,
                )
                .await?
            }
            (
                JudgeKind::Review,
                Some(task),
                Some(ReviewWant {
                    mode:
                        ReviewMode::PreMerge {
                            pr_candidates,
                            no_code,
                            worker_branch,
                            parked_at,
                            skip_pr_wait,
                        },
                }),
            ) => {
                use crate::worktree::{ReviewBase, ReviewTarget};
                let (has_pr, pr_ref, fallback_reason) = if *no_code {
                    (false, None, Some("task notes declare pr: none".to_owned()))
                } else {
                    match resolve_task_pr(&*self.gh, project, task, pr_candidates).await {
                        // Deterministic $0 pre-review gate on open PRs:
                        // 1. Explicit CONFLICTING/DIRTY -> bounce to open for conflict rework.
                        // 2. Explicit BEHIND -> call `gh pr update-branch` deterministically
                        //    (bouncing on conflict, else deferring for fresh CI).
                        // 3. Checks::Failed -> bounce to open with Trail Rule note naming failed
                        //    checks and headRefOid.
                        // 4. Checks::Pending within bounded CI wait cap -> defer without LLM.
                        ResolvedTaskPr::Found { url: pr_url, pr } if pr.state == PrState::Open => {
                            if pr.merge_state == MergeState::Conflict {
                                let detail = client.task(task).await.with_context(|| {
                                    format!(
                                        "reading {task} before bouncing conflicting PR {pr_url}"
                                    )
                                })?;
                                let dispatch_agent = self.dispatch_agent();
                                if reopen_conflicting_review_task(
                                    &dispatch_agent,
                                    client,
                                    &detail,
                                    &pr_url,
                                    &pr,
                                    None,
                                )
                                .await?
                                {
                                    self.state.merges.remove(task);
                                }
                                return Ok(StartOutcome::Bounced);
                            }
                            if let Checks::Failed(ref names) = pr.checks {
                                if pr.only_billing_refused_failures() {
                                    let ci_wait_cap = self.ctx.config.review_ci_wait();
                                    if within_ci_wait(*parked_at, now, ci_wait_cap) {
                                        let until = *parked_at + ci_wait_cap;
                                        let cause = format!(
                                            "{task} PR {pr_url} checks ({}) were refused by GitHub Actions billing/budget limits; waiting for fallback CI until {until}",
                                            pr.billing_refused_checks.join(", ")
                                        );
                                        self.record_hold(
                                            "review_wait",
                                            &board.slug,
                                            &want.title,
                                            0,
                                            &cause,
                                            now,
                                        );
                                        tracing::info!("review of {task}: {cause}");
                                        return Ok(StartOutcome::Waited);
                                    }
                                } else {
                                    let detail = client.task(task).await.with_context(|| {
                                        format!(
                                            "reading {task} before bouncing failed-CI PR {pr_url}"
                                        )
                                    })?;
                                    let dispatch_agent = self.dispatch_agent();
                                    if reopen_failed_checks_review_task(
                                        &dispatch_agent,
                                        client,
                                        &detail,
                                        &pr_url,
                                        &pr,
                                        names,
                                        None,
                                    )
                                    .await?
                                    {
                                        self.state.merges.remove(task);
                                    }
                                    return Ok(StartOutcome::Bounced);
                                }
                            }
                            if pr.merge_state == MergeState::Behind {
                                match self.gh.update_branch(project, &pr_url).await {
                                    Ok(Updated::Done) => {
                                        let cause = format!(
                                            "{REVIEW_BRANCH_UPDATED_REASON_PREFIX} {pr_url} from `{}` for {task}; deferring LLM review until fresh checks settle",
                                            pr.base_ref
                                        );
                                        self.record_hold(
                                            "review_wait",
                                            &board.slug,
                                            &want.title,
                                            0,
                                            &cause,
                                            now,
                                        );
                                        tracing::info!("review of {task}: {cause}");
                                        return Ok(StartOutcome::Waited);
                                    }
                                    Ok(Updated::Conflict) => {
                                        let detail = client.task(task).await.with_context(|| {
                                            format!(
                                                "reading {task} before bouncing conflicting PR {pr_url} after update-branch"
                                            )
                                        })?;
                                        let dispatch_agent = self.dispatch_agent();
                                        if reopen_conflicting_review_task(
                                            &dispatch_agent,
                                            client,
                                            &detail,
                                            &pr_url,
                                            &pr,
                                            None,
                                        )
                                        .await?
                                        {
                                            self.state.merges.remove(task);
                                        }
                                        return Ok(StartOutcome::Bounced);
                                    }
                                    Err(err) => {
                                        tracing::warn!(
                                            "review of {task}: gh pr update-branch failed for behind PR {pr_url}: {err:#}; continuing pre-review checks"
                                        );
                                    }
                                }
                            }
                            if pr.checks == Checks::Pending {
                                let ci_wait_cap = self.ctx.config.review_ci_wait();
                                if within_ci_wait(*parked_at, now, ci_wait_cap) {
                                    let until = *parked_at + ci_wait_cap;
                                    let cause = format!(
                                        "{task} PR {pr_url} has pending CI checks; waiting until {until} ({}s cap) before spawning LLM review",
                                        ci_wait_cap.num_seconds()
                                    );
                                    self.record_hold(
                                        "review_wait",
                                        &board.slug,
                                        &want.title,
                                        0,
                                        &cause,
                                        now,
                                    );
                                    tracing::info!("review of {task}: {cause}");
                                    return Ok(StartOutcome::Waited);
                                }
                            }
                            if !pr.cross_repository {
                                if !pr.head_ref.is_empty() {
                                    (true, Some(pr.head_ref), None)
                                } else {
                                    (
                                        true,
                                        None,
                                        Some(format!("pull request {pr_url} has no head branch")),
                                    )
                                }
                            } else {
                                (
                                    true,
                                    None,
                                    Some(format!(
                                        "pull request {pr_url} is from a fork and not on origin"
                                    )),
                                )
                            }
                        }
                        // A merged pull request's head branch may be deleted or pre-squash:
                        // review the landed code on its base branch instead.
                        ResolvedTaskPr::Found { url: pr_url, pr }
                            if pr.state == PrState::Merged =>
                        {
                            if !pr.base_ref.is_empty() {
                                (true, Some(pr.base_ref), None)
                            } else {
                                (
                                    true,
                                    None,
                                    Some(format!(
                                        "merged pull request {pr_url} has no base branch"
                                    )),
                                )
                            }
                        }
                        // A fork's branch is not on `origin`.
                        ResolvedTaskPr::Found { url: pr_url, pr } if !pr.cross_repository => {
                            if !pr.head_ref.is_empty() {
                                (true, Some(pr.head_ref), None)
                            } else {
                                (
                                    true,
                                    None,
                                    Some(format!("pull request {pr_url} has no head branch")),
                                )
                            }
                        }
                        ResolvedTaskPr::Found { url: pr_url, .. } => (
                            true,
                            None,
                            Some(format!(
                                "pull request {pr_url} is from a fork and not on origin"
                            )),
                        ),
                        ResolvedTaskPr::ReadError { url, error } => {
                            (true, None, Some(format!("reading {url}: {error}")))
                        }
                        ResolvedTaskPr::None => (false, None, None),
                    }
                };
                let target = if let Some(branch) = pr_ref.as_deref() {
                    ReviewTarget::PullRequest(branch)
                } else if !has_pr && !*no_code {
                    match worker_branch.as_deref() {
                        Some(branch) => ReviewTarget::TaskBranch(branch),
                        None => ReviewTarget::None,
                    }
                } else {
                    ReviewTarget::None
                };
                let waiting_without_target = !has_pr
                    && !*no_code
                    && !*skip_pr_wait
                    && matches!(target, ReviewTarget::None)
                    && within_pr_wait(*parked_at, now);
                if waiting_without_target
                    && crate::worktree::is_repo_top(project)
                        .await
                        .context("checking the review judge's repository")?
                {
                    let until = *parked_at + REVIEW_PR_WAIT;
                    let cause = format!(
                        "{task} has no PR recorded yet and no worker branch; waiting until {until} ({}s from park) before starting on the default base",
                        REVIEW_PR_WAIT.num_seconds()
                    );
                    self.record_hold("review_wait", &board.slug, &want.title, 0, &cause, now);
                    tracing::info!("review of {task}: {cause}");
                    return Ok(StartOutcome::Waited);
                }
                let default_base = self.ctx.config.base_branch(&board.slug, repo_key);
                match crate::worktree::review_worktree_with_base(
                    project,
                    task,
                    target,
                    default_base,
                    now,
                )
                .await
                .context("preparing the review judge's worktree")?
                {
                    None => (None, None),
                    Some(prepared) => match prepared.source {
                        ReviewBase::PullRequest => (Some(prepared.worktree), None),
                        ReviewBase::TaskBranch => {
                            tracing::info!(
                                "review of {task}: no PR recorded yet; starting on worker branch {}",
                                prepared.worktree.base
                            );
                            let note =
                                crate::brief::review_task_branch_note(&prepared.worktree.base);
                            (Some(prepared.worktree), Some(note))
                        }
                        ReviewBase::DefaultBase => {
                            if !has_pr
                                && !*no_code
                                && !*skip_pr_wait
                                && within_pr_wait(*parked_at, now)
                            {
                                let until = *parked_at + REVIEW_PR_WAIT;
                                let branch_desc = worker_branch
                                    .as_deref()
                                    .map(|b| format!("worker branch `{b}` is not on origin yet"))
                                    .unwrap_or_else(|| "no worker branch is recorded".to_owned());
                                let cause = format!(
                                    "{task} has no PR recorded yet and {branch_desc}; waiting until {until} ({}s from park) before starting on {}",
                                    REVIEW_PR_WAIT.num_seconds(),
                                    prepared.worktree.base
                                );
                                self.record_hold(
                                    "review_wait",
                                    &board.slug,
                                    &want.title,
                                    0,
                                    &cause,
                                    now,
                                );
                                tracing::info!("review of {task}: {cause}");
                                return Ok(StartOutcome::Waited);
                            }
                            let reason = prepared
                                .fetch_error
                                .or(fallback_reason)
                                .unwrap_or_else(|| "no PR or worker branch resolved".to_owned());
                            tracing::warn!(
                                "review of {task}: {reason}; starting from {}",
                                prepared.worktree.base
                            );
                            let note = crate::brief::review_default_base_note(
                                &prepared.worktree.base,
                                *no_code,
                            );
                            (Some(prepared.worktree), Some(note))
                        }
                    },
                }
            }
            _ => (None, None),
        };
        if worktree.is_some() {
            let repo_keys = super::repo_keys_for_run(repo_key, board, None);
            self.clear_tcc_repo_backoff(&repo_keys, project);
        }
        if want.kind == JudgeKind::Review
            && !self.daemon_worktrees
            && worktree.is_some()
            && let Some(cache_note) = self
                .t3_review_build_cache_note(project, repo_key, &want.tasks, "")
                .await
        {
            worktree_note = Some(super::append_worktree_note(worktree_note, &cache_note));
        }
        let working_branch = (want_brief_kind == crate::brief::JudgeKind::Verdict)
            .then(|| {
                crate::brief::resolve_working_branch(
                    &self.ctx.config,
                    &board.slug,
                    &board.repos,
                    repo_key,
                    project,
                )
            })
            .flatten();
        let mut brief = crate::brief::judge_brief_for_branch(
            want_brief_kind,
            &board.slug,
            &want.tasks,
            worktree_note.as_deref(),
            working_branch.as_deref(),
            self.runner.kind() == "t3",
        );
        if want_brief_kind == crate::brief::JudgeKind::Review {
            crate::brief::append_review_deploy_mode_assignment(&mut brief, board.deploy_mode);
            crate::brief::append_review_board_repos_assignment(&mut brief, &board.repos);
        }
        crate::brief::append_judge_board_deploy_rules(
            &mut brief,
            self.ctx
                .config
                .judge_board_deploy_rules(&board.slug, &board.repos, want_brief_kind)
                .as_deref(),
        );
        let run_label = want
            .tasks
            .first()
            .map_or_else(|| board.slug.to_string(), ToString::to_string);
        let run_id = format!(
            "judge-{}-{run_label}-{}",
            want_brief_kind.as_str(),
            now.format("%Y%m%d-%H%M%S")
        );
        let cost_units = device::cost_units_for_judge(want.kind);
        let intended_branch = worktree.as_ref().map(|w| w.branch.clone());

        let preassigned_agent_id = (self.runner.kind() == "acp")
            .then(|| format!("antigravity:{run_id}").parse::<AgentId>().ok())
            .flatten();
        // Write-before-act: commit `local_runs` intent and judge record into `daemon.db`
        // BEFORE creating any git worktree or spawning the runner (agent-board-539).
        let mut run = JudgeRun {
            board: board.slug.clone(),
            kind: want.kind,
            tasks: want.tasks,
            thread: None,
            runner: Some(self.runner.kind().to_owned()),
            agent_id: preassigned_agent_id.clone(),
            worktree_id: None,
            worktree_path: None,
            run_id: Some(run_id.clone()),
            title: want.title,
            started_at: now,
            registered: false,
            noted: false,
            worktree_note,
            after_merge,
        };
        let mut local_run = LocalRunRecord {
            run_id: run_id.clone(),
            task_id: run.tasks.first().cloned(),
            board: board.slug.clone(),
            kind: run.kind_name().to_owned(),
            runner: self.runner.kind().to_owned(),
            session_id: None,
            worktree_path: None,
            branch: intended_branch,
            cost_units,
            pid: None,
            process_identity: None,
            state: LocalRunState::Intent,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: serde_json::to_string(&run).ok(),
        };
        self.db.upsert_local_run(&local_run)?;
        self.put_run(&run);
        if let Err(err) = self.save_at(now) {
            self.state.judges.retain(|r| !r.same(&run));
            let _ = self
                .db
                .update_local_run_state(&run_id, LocalRunState::Failed, None, now);
            return Err(err);
        }
        self.sync_resource_ledger(now);

        let (workdir, spec_worktree) = if self.daemon_worktrees
            && let Some(spec) = &worktree
        {
            match self
                .worktrees
                .create(
                    project,
                    repo_key,
                    &run_id,
                    spec,
                    crate::worktree::WorktreePurpose::Review,
                    now,
                )
                .await
            {
                Ok(managed) => {
                    if run.kind == JudgeKind::Review {
                        self.seed_review_worktree_build_cache(
                            project,
                            repo_key,
                            &run.tasks,
                            &run_id,
                            &managed.path,
                            now,
                        )
                        .await;
                    }
                    run.worktree_id = Some(managed.id);
                    run.worktree_path = Some(managed.path.clone());
                    local_run.branch = Some(managed.branch);
                    local_run.worktree_path = Some(managed.path.clone());
                    local_run.state = LocalRunState::Starting;
                    local_run.updated_at = now;
                    local_run.meta_json = serde_json::to_string(&run).ok();
                    self.put_run(&run);
                    let persisted = self
                        .db
                        .upsert_local_run(&local_run)
                        .and_then(|()| self.save_at(now));
                    if let Err(err) = persisted {
                        self.state.judges.retain(|r| !r.same(&run));
                        let _ = self.db.update_local_run_state(
                            &run_id,
                            LocalRunState::Failed,
                            None,
                            now,
                        );
                        self.sync_resource_ledger(now);
                        if let Some(wt_id) = run.worktree_id.as_deref() {
                            self.cleanup_worktree(wt_id, now).await;
                        }
                        return Err(err);
                    }
                    (managed.path, None)
                }
                Err(err) => {
                    self.state.judges.retain(|r| !r.same(&run));
                    let _ =
                        self.db
                            .update_local_run_state(&run_id, LocalRunState::Failed, None, now);
                    self.sync_resource_ledger(now);
                    let _ = self.save_at(now);
                    return Err(err.context("creating daemon-managed judge worktree"));
                }
            }
        } else {
            local_run.state = LocalRunState::Starting;
            local_run.updated_at = now;
            self.db.upsert_local_run(&local_run)?;
            (project.to_path_buf(), worktree)
        };
        let model = if run.kind == JudgeKind::Review && run.after_merge {
            self.ctx
                .config
                .model_for_review(crate::config::ReviewEffort::Medium, self.runner.kind())
        } else {
            self.ctx
                .config
                .model_for_judge_run(run.kind, self.runner.kind())
        };
        let mut metadata = BTreeMap::from([
            ("board".to_owned(), board.slug.to_string()),
            ("kind".to_owned(), format!("judge:{}", run.kind_name())),
        ]);
        if let Err(err) = self.verify_run_workdir_before_spawn(
            &board.slug,
            run.tasks.first(),
            None,
            run.kind_name(),
            self.runner.kind(),
            &workdir,
            run.worktree_id.as_deref(),
            local_run.branch.as_deref(),
            "pre_register",
            now,
        ) {
            self.state.judges.retain(|r| !r.same(&run));
            let _ = self
                .db
                .update_local_run_state(&run_id, LocalRunState::Failed, None, now);
            self.sync_resource_ledger(now);
            let _ = self.save_at(now);
            if let Some(wt_id) = run.worktree_id.as_deref() {
                self.cleanup_worktree(wt_id, now).await;
            }
            return Err(err);
        }
        if let Some(agent_id) = &preassigned_agent_id {
            metadata.insert("agent_id".to_owned(), agent_id.to_string());
            // Register pre-assigned ACP judge before spawning so Call #1 already holds judge
            // rights even before `spawn()` returns; `register_run` retries if this fails.
            if client
                .register_judge(
                    &run.board,
                    &RegisterJudge {
                        agent: agent_id.clone(),
                        kind: run.kind,
                        tasks: run.tasks.clone(),
                    },
                )
                .await
                .is_ok()
            {
                run.registered = true;
            }
        }
        if preassigned_agent_id.is_some()
            && let Err(err) = self.verify_run_workdir_before_spawn(
                &board.slug,
                run.tasks.first(),
                None,
                run.kind_name(),
                self.runner.kind(),
                &workdir,
                run.worktree_id.as_deref(),
                local_run.branch.as_deref(),
                "pre_spawn",
                now,
            )
        {
            self.state.judges.retain(|r| !r.same(&run));
            let _ = self
                .db
                .update_local_run_state(&run_id, LocalRunState::Failed, None, now);
            self.sync_resource_ledger(now);
            let _ = self.save_at(now);
            if let Some(wt_id) = run.worktree_id.as_deref() {
                self.cleanup_worktree(wt_id, now).await;
            }
            if let Some(agent_id) = &preassigned_agent_id
                && let Err(end_err) = client.end_judge(&run.board, agent_id).await
            {
                tracing::warn!(
                    "ending pre-registered {} judge {agent_id} on {} after missing worktree: {end_err:#}",
                    run.kind_name(),
                    run.board
                );
            }
            return Err(err);
        }
        let spec = RunSpec {
            run_id: run_id.clone(),
            title: run.title.clone(),
            prompt: brief,
            model,
            worktree: spec_worktree,
            metadata,
        };
        let handle = match self.runner.spawn(&spec, &workdir).await {
            Ok(handle) => handle,
            Err(err) => {
                if let Some(wt_id) = run.worktree_id.as_deref() {
                    self.cleanup_worktree(wt_id, now).await;
                }
                // T3 spawns can time out after the server already created the thread, so
                // T3 keeps the pending `JudgeRun` in `state.judges` for `settle_judge_starts`
                // (`find_judge_thread`) to reconcile on the next tick. Non-T3 runners (such
                // as ACP) tear down locally on spawn failure and never have a T3 thread to
                // discover, so roll back local state and any pre-registered server judge now.
                if self.runner.kind() != "t3" {
                    self.state.judges.retain(|r| !r.same(&run));
                    let _ =
                        self.db
                            .update_local_run_state(&run_id, LocalRunState::Failed, None, now);
                    self.sync_resource_ledger(now);
                    let _ = self.save_at(now);
                    if let Some(agent_id) = &preassigned_agent_id
                        && let Err(end_err) = client.end_judge(&run.board, agent_id).await
                    {
                        tracing::warn!(
                            "ending pre-registered {} judge {agent_id} on {} after spawn failure: {end_err:#}",
                            run.kind_name(),
                            run.board
                        );
                    }
                }
                return Err(err);
            }
        };
        let thread = handle.native_id.clone();
        let resolved_agent = if self.runner.kind() == "t3" {
            thread_agent(&thread)
                .with_context(|| format!("t3 started thread {thread:?}; archive it in T3"))?
        } else {
            handle.resolve_agent_id()?
        };
        if handle.runner == "t3" {
            tracing::info!(
                "started {} judge thread {thread} for {} on {}",
                run.kind_name(),
                run.names(),
                board.slug
            );
        } else {
            tracing::info!(
                "started {} judge {thread} ({}) for {} on {}",
                run.kind_name(),
                handle.runner,
                run.names(),
                board.slug
            );
        }
        run.thread = Some(thread.clone());
        run.runner = Some(handle.runner.clone());
        run.agent_id = Some(resolved_agent);
        local_run.session_id = Some(thread);
        local_run.runner = handle.runner;
        local_run.state = LocalRunState::Running;
        local_run.updated_at = now;
        local_run.meta_json = serde_json::to_string(&run).ok();
        self.db.upsert_local_run(&local_run)?;
        if run.kind == JudgeKind::Goal {
            self.state.goal_due.remove(&board.slug);
        }
        self.put_run(&run);
        self.sync_resource_ledger(now);
        self.save_at(now)?;
        // Tried again on the next reconcile.
        if let Err(err) = self.register_run(client, &mut run).await {
            tracing::warn!(
                "registering the {} judge of {}: {err:#}",
                run.kind_name(),
                run.names()
            );
        }
        self.put_run(&run);
        let _ = self.save_at(now);
        Ok(StartOutcome::Started)
    }

    /// Closes a task in `review` that a judge passed: merges its pull request once it can
    /// be merged, then either records an after-merge handoff (returning `Some`) when the
    /// pass listed `after merge:` checks or finishes the task once its worker no longer runs.
    #[allow(clippy::too_many_arguments)]
    async fn close_reviewed(
        &mut self,
        board: &Board,
        agent: &AgentId,
        client: &Client,
        project: &Path,
        detail: &TaskDetail,
        pass: &Note,
        running_reviews: &BTreeSet<TaskId>,
        now: Timestamp,
    ) -> Result<Option<AfterMergeHandoff>> {
        let task = &detail.task;
        // Its worker may still write its report, or push to the pull request: nothing is
        // merged or finished while it runs.
        if let Some(owner) = task.owner.as_ref().filter(|owner| *owner != agent) {
            let running = match client.agent_info(owner).await {
                Ok(info) => info.state == AgentState::Running,
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => false,
                Err(err) => return Err(err.context(format!("reading {owner}"))),
            };
            if running {
                return Ok(None);
            }
        }
        let manual_deploy = board.deploy_mode == board_proto::DeployMode::Manual;
        let left_checks = after_merge_checks(&pass.text);
        let mut merged = None;
        let passed = passed_pr(detail, pass, &board.repos);
        // Reject loop-capped after-merge passes BEFORE calling `advance_pr` so a capped
        // follow-up PR is never merged before being voided and reopened.
        if !manual_deploy && !left_checks.is_empty() {
            let planned_pr = match &passed {
                PassedPr::None => Some(None),
                PassedPr::Url(url) => Some(Some(url.as_str())),
                PassedPr::Unclear(_) => None,
            };
            if let Some(pr_opt) = planned_pr
                && after_merge_loop_detected(detail, pass.id, pr_opt)
            {
                let text = clip_note(format!(
                    "finding: the after-merge review pass still left post-merge checks unrun (`after merge:` lines remained after the merge): {}",
                    left_checks.join("; ")
                ));
                add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
                reopen_passed_task(
                    agent,
                    client,
                    task,
                    "its after-merge review pass left post-merge checks unrun",
                )
                .await?;
                self.state.merges.remove(&task.id);
                return Ok(None);
            }
        }
        if passed != PassedPr::None {
            let parked_at = parked_in_review_at(detail);
            let mut merge = match self.state.merges.get(&task.id) {
                // A clock set back, or a fresh review round, reads at once.
                Some(merge)
                    if merge.read_at >= parked_at
                        && (TimeDelta::zero()..PR_READ_EVERY).contains(&(now - merge.read_at)) =>
                {
                    return Ok(None);
                }
                Some(merge) => {
                    let mut m = merge.clone();
                    m.reset_if_before(parked_at);
                    m
                }
                None => Merge::new(now),
            };
            merge.read_at = now;
            self.state.merges.insert(task.id.clone(), merge.clone());
            let url = match passed {
                PassedPr::Url(url) => url,
                PassedPr::Unclear(why) => {
                    let _ = handle_unclear_pr(board, agent, client, detail, pass, &why).await?;
                    self.state.merges.remove(&task.id);
                    return Ok(None);
                }
                PassedPr::None => unreachable!("checked above"),
            };
            let pr = self
                .gh
                .view(project, &url)
                .await
                .with_context(|| format!("reading {url}"))?;
            if pr.state == PrState::Open {
                match check_shared_pr_merge_gate(
                    board,
                    agent,
                    client,
                    detail,
                    pass,
                    &url,
                    &pr,
                    Some(project),
                    running_reviews,
                )
                .await?
                {
                    SharedPrGateOutcome::Clear => {}
                    SharedPrGateOutcome::Held(_) => {
                        merge.clear_hold();
                        self.state.merges.insert(task.id.clone(), merge);
                        return Ok(None);
                    }
                    SharedPrGateOutcome::SelfReReviewRequested(_) => {
                        self.state.merges.remove(&task.id);
                        return Ok(None);
                    }
                }
            }
            match advance_pr(
                agent,
                client,
                &*self.gh,
                project,
                detail,
                &url,
                pr,
                &mut self.state.merges,
                &mut merge,
                now,
            )
            .await?
            {
                AdvanceOutcome::Merged(pr) => merged = Some(pr),
                AdvanceOutcome::Reopened(_)
                | AdvanceOutcome::BlockedForReview { .. }
                | AdvanceOutcome::Deferred { .. } => return Ok(None),
            }
        }
        if !left_checks.is_empty() {
            if manual_deploy {
                let already_noted = detail
                    .notes
                    .iter()
                    .any(|n| n.id > pass.id && n.text.starts_with(MANUAL_DEPLOY_SKIP_NOTE_PREFIX));
                if !already_noted {
                    let note_text = clip_note(format!(
                        "{MANUAL_DEPLOY_SKIP_NOTE_PREFIX} (pass #{}): {}; closing task on merge",
                        pass.id,
                        left_checks.join("; ")
                    ));
                    add_note(client, &task.id, agent, NoteKind::Note, note_text).await?;
                }
                tracing::info!(
                    "{}: board deploy_mode=manual; skipped {} post-merge check(s) and finishing task on merge",
                    task.id,
                    left_checks.len()
                );
            } else {
                let current_pr = merged.as_ref().map(|pr| pr.url.as_str());
                if after_merge_loop_detected(detail, pass.id, current_pr) {
                    let text = clip_note(format!(
                        "finding: the after-merge review pass still left post-merge checks unrun (`after merge:` lines remained after the merge): {}",
                        left_checks.join("; ")
                    ));
                    add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
                    reopen_passed_task(
                        agent,
                        client,
                        task,
                        "its after-merge review pass left post-merge checks unrun",
                    )
                    .await?;
                    self.state.merges.remove(&task.id);
                    return Ok(None);
                }
                let note_text =
                    format_after_merge_ready_note(pass.id, merged.as_ref(), &left_checks);
                add_note(client, &task.id, agent, NoteKind::Note, note_text).await?;
                self.state.merges.remove(&task.id);
                tracing::info!(
                    "{}: merged (or no PR); starting after-merge review judge for {} left check(s)",
                    task.id,
                    left_checks.len()
                );
                return Ok(Some(AfterMergeHandoff {
                    pr: merged.as_ref().map(|pr| pr.url.clone()),
                    base_ref: merged
                        .as_ref()
                        .and_then(|pr| (!pr.base_ref.is_empty()).then(|| pr.base_ref.clone())),
                    merge_commit: merged.as_ref().and_then(|pr| pr.merge_commit.clone()),
                }));
            }
        }
        let mut evidence = Vec::new();
        if let Some(pr) = &merged {
            evidence.push(NewEvidence {
                kind: EvidenceKind::Pr,
                value: pr.url.clone(),
                exit_code: None,
            });
            if let Some(commit) = &pr.merge_commit {
                evidence.push(NewEvidence {
                    kind: EvidenceKind::Commit,
                    value: commit.clone(),
                    exit_code: None,
                });
            }
        }
        evidence.extend(collect_pass_checks(detail, pass));
        if evidence.is_empty() {
            evidence.push(NewEvidence {
                kind: EvidenceKind::Artifact,
                value: format!("the review pass in note #{} of {}", pass.id, task.id),
                exit_code: None,
            });
        }
        let mut version = task.version;
        if task.owner.as_ref() != Some(agent) {
            let handed = client
                .update_task(
                    &task.id,
                    &UpdateTask {
                        agent: Some(agent.clone().into()),
                        version,
                        status: None,
                        title: None,
                        body: None,
                        acceptance: None,
                        priority: None,
                        blockers: None,
                        blocked_reason: None,
                        auto: None,
                        not_before: None,
                        rank: None,
                        owner: Some(agent.clone()),
                        reason: None,
                        repo: None,
                        weight: None,
                        resource_units: None,
                        requires: None,
                        tolerations: None,
                        conflict_keys: None,
                        affinity: None,
                        preferred_runner: None,
                        size: None,
                        cooled: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                        parent: None,
                    },
                )
                .await
                .with_context(|| format!("handing {} to the dispatcher", task.id))?;
            version = handed.version;
        }
        client
            .done(
                &task.id,
                &DoneTask {
                    agent: agent.clone(),
                    version,
                    evidence,
                    summary: Some(passed_summary(&pass.text)),
                    take: false,
                },
            )
            .await
            .with_context(|| format!("finishing {}", task.id))?;
        self.state.merges.remove(&task.id);
        let lease_repos = board_proto::lease_repos_from_history(&detail.history);
        let slug = match self.host_project_for_run_with_leases(board, Some(task), &lease_repos) {
            Ok((repo_key, host_project)) => {
                crate::worktree::repo_slug(repo_key.as_deref(), &host_project)
            }
            Err(_) => crate::worktree::repo_slug(None, project),
        };
        let _ = self
            .worktrees
            .remove_task_build_cache(&slug, &task.id)
            .await;
        match &merged {
            Some(pr) => tracing::info!(
                "{}: finished after its review pass; {} is merged",
                task.id,
                pr.url
            ),
            None => tracing::info!(
                "{}: finished after its review pass; no pull request",
                task.id
            ),
        }
        Ok(None)
    }
}

/// Moves the pull request of a passed task toward its merge, shared by both legacy board-lease
/// dispatch and the pull-dispatch [`crate::deterministic_runner::DeterministicRunner`].
///
/// Conflicts and closed PRs immediately void the pass and reopen the task. Failed checks,
/// persistent drafts, and `MergeState::Waits` holds after checks pass are tracked per head
/// commit for [`PR_HOLD_WAIT`]: once that wait elapses on one commit, the dispatcher voids the
/// pass and reopens the task, or wakes the user with an `action` ask and moves the task to
/// `blocked` when only a human review is missing (`ReviewDecision::ReviewRequired`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn advance_pr(
    agent: &AgentId,
    client: &Client,
    gh: &dyn Gh,
    project: &Path,
    detail: &TaskDetail,
    url: &str,
    pr: PullRequest,
    merges: &mut BTreeMap<TaskId, Merge>,
    merge: &mut Merge,
    now: Timestamp,
) -> Result<AdvanceOutcome> {
    let task = &detail.task;
    match pr.state {
        PrState::Merged => {
            merge.clear_hold();
            return Ok(AdvanceOutcome::Merged(pr));
        }
        PrState::Closed => {
            let why = format!("its pull request {url} was closed without a merge");
            reopen_passed_task(agent, client, task, &why).await?;
            merges.remove(&task.id);
            return Ok(AdvanceOutcome::Reopened(why));
        }
        PrState::Open => {}
    }
    let short_head: String = pr.head_oid.chars().take(12).collect();
    let hold_mins = PR_HOLD_WAIT.num_minutes();
    let conflict = format!(
        "its pull request {url} conflicts with its base branch. Resolve the conflict on the pull request's branch `{}`",
        pr.head_ref
    );
    let head_sha = Some(pr.head_oid.clone());
    match (pr.merge_state, pr.draft, &pr.checks) {
        (MergeState::Conflict, _, _) => {
            reopen_passed_task(agent, client, task, &conflict).await?;
            merges.remove(&task.id);
            Ok(AdvanceOutcome::Reopened(conflict))
        }
        (_, true, _) => {
            let expired = merge.track_hold(MergeHoldKind::Draft, &pr.head_oid, now);
            merges.insert(task.id.clone(), merge.clone());
            if expired {
                let why = format!(
                    "its pull request {url} stayed a draft at commit {short_head} for {hold_mins} minutes. Mark it ready for review on branch `{}`",
                    pr.head_ref
                );
                reopen_passed_task(agent, client, task, &why).await?;
                merges.remove(&task.id);
                return Ok(AdvanceOutcome::Reopened(why));
            }
            match gh.ready(project, url).await {
                Ok(()) => {
                    tracing::info!("{}: {url} was a draft; marked it ready for review", task.id);
                    Ok(AdvanceOutcome::Deferred {
                        reason:
                            "marked draft PR ready for review; waiting for merge state and checks"
                                .to_owned(),
                        head_sha,
                    })
                }
                Err(err) => {
                    tracing::warn!("{}: marking draft {url} ready failed: {err:#}", task.id);
                    Ok(AdvanceOutcome::Deferred {
                        reason: format!("marking draft PR ready failed: {err:#}"),
                        head_sha,
                    })
                }
            }
        }
        (MergeState::Behind, false, _) => {
            merge.clear_hold();
            merges.insert(task.id.clone(), merge.clone());
            match gh.update_branch(project, url).await? {
                Updated::Done => {
                    tracing::info!("{}: {url} was behind its base; updated its branch", task.id);
                    Ok(AdvanceOutcome::Deferred {
                        reason: "updated PR branch from base; waiting for checks".to_owned(),
                        head_sha,
                    })
                }
                Updated::Conflict => {
                    reopen_passed_task(agent, client, task, &conflict).await?;
                    merges.remove(&task.id);
                    Ok(AdvanceOutcome::Reopened(conflict))
                }
            }
        }
        (MergeState::Unknown, false, _) => {
            // GitHub is still asynchronously recomputing mergeability (e.g. seconds after a
            // sibling PR merged into base). Defer cleanly without charging MergeWaits or
            // emitting premature check-failure findings, while bounding persistent UNKNOWN
            // stalls by `PR_HOLD_WAIT`.
            let expired = merge.track_hold(MergeHoldKind::UnknownMergeable, &pr.head_oid, now);
            merges.insert(task.id.clone(), merge.clone());
            if expired {
                let why = format!(
                    "GitHub kept reporting UNKNOWN mergeability for {url} at commit {short_head} for {hold_mins} minutes. Check the pull request on branch `{}`",
                    pr.head_ref
                );
                reopen_passed_task(agent, client, task, &why).await?;
                merges.remove(&task.id);
                return Ok(AdvanceOutcome::Reopened(why));
            }
            Ok(AdvanceOutcome::Deferred {
                reason: MERGE_REASON_COMPUTING_MERGEABILITY.to_owned(),
                head_sha,
            })
        }
        (_, false, Checks::Failed(names)) => {
            if pr.only_billing_refused_failures() {
                let refused = pr.billing_refused_checks.join(", ");
                let msg = format!(
                    "GitHub Actions refused check(s) {refused} on {url} at commit {short_head} for billing/budget limits; deferring merge without voiding the standing review: pass while waiting for fallback CI or retry."
                );
                Box::pin(record_billing_refusal_hold_note(
                    agent,
                    client,
                    detail,
                    url,
                    &short_head,
                    "checks_refused",
                    &msg,
                ))
                .await?;
                merge.clear_hold();
                merges.insert(task.id.clone(), merge.clone());
                return Ok(AdvanceOutcome::Deferred {
                    reason: format!(
                        "deferred on recognized GitHub Actions billing refusal ({refused}) at {short_head}; review: pass preserved while waiting for fallback CI or retry"
                    ),
                    head_sha,
                });
            }
            let parked_at = parked_in_review_at(detail);
            let already_noted_on_board = detail.notes.iter().any(|n| {
                n.kind == NoteKind::Finding
                    && n.at >= parked_at
                    && n.text.contains(url)
                    && n.text.contains(&short_head)
            });
            let seen_locally = merge.failed_head.as_deref() == Some(pr.head_oid.as_str());
            if !seen_locally && !already_noted_on_board {
                let text = clip_note(format!(
                    "finding: the checks {} of {url} failed at commit {short_head}. The dispatcher merges it once every check passes.",
                    names.join(", "),
                ));
                add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
            }
            merge.failed_head = Some(pr.head_oid.clone());
            let expired = merge.track_hold(MergeHoldKind::FailedChecks, &pr.head_oid, now);
            merges.insert(task.id.clone(), merge.clone());
            if expired {
                let why = format!(
                    "the checks {} of {url} kept failing at commit {short_head} for {hold_mins} minutes. Fix the checks on branch `{}`",
                    names.join(", "),
                    pr.head_ref
                );
                reopen_passed_task(agent, client, task, &why).await?;
                merges.remove(&task.id);
                return Ok(AdvanceOutcome::Reopened(why));
            }
            Ok(AdvanceOutcome::Deferred {
                reason: format!("checks failed on {short_head}: {}", names.join(", ")),
                head_sha,
            })
        }
        (MergeState::Clean, false, Checks::Passed) => {
            merge.clear_hold();
            merges.insert(task.id.clone(), merge.clone());
            let submitted = gh
                .merge(project, url, &pr.head_oid)
                .await
                .with_context(|| format!("merging {url}"))?;
            match submitted {
                MergeSubmit::Submitted => tracing::info!("{}: merged {url}", task.id),
                MergeSubmit::AlreadyInProgress => tracing::info!(
                    "{}: merge of {url} is already in progress or completed on GitHub; re-reading PR state",
                    task.id
                ),
            }
            let after = gh
                .view(project, url)
                .await
                .with_context(|| format!("re-reading {url} after merge"))?;
            if after.state == PrState::Merged {
                Ok(AdvanceOutcome::Merged(after))
            } else {
                let reason = match submitted {
                    MergeSubmit::Submitted => {
                        "merge submitted; waiting for GitHub to report merged state"
                    }
                    MergeSubmit::AlreadyInProgress => MERGE_REASON_ALREADY_IN_PROGRESS,
                };
                Ok(AdvanceOutcome::Deferred {
                    reason: reason.to_owned(),
                    head_sha: Some(after.head_oid),
                })
            }
        }
        (MergeState::Waits, false, Checks::Passed) => match pr.review_decision {
            ReviewDecision::ReviewRequired => {
                let expired = merge.track_hold(MergeHoldKind::ReviewRequired, &pr.head_oid, now);
                merges.insert(task.id.clone(), merge.clone());
                if expired {
                    let (ask_id, reason) =
                        ask_for_human_review(agent, client, task, url, &short_head).await?;
                    merges.remove(&task.id);
                    return Ok(AdvanceOutcome::BlockedForReview { ask_id, reason });
                }
                Ok(AdvanceOutcome::Deferred {
                    reason: format!("waiting on required human review for {url} at {short_head}"),
                    head_sha,
                })
            }
            ReviewDecision::ChangesRequested => {
                let expired = merge.track_hold(MergeHoldKind::ChangesRequested, &pr.head_oid, now);
                merges.insert(task.id.clone(), merge.clone());
                if expired {
                    let why = format!(
                        "changes were requested on pull request {url} at commit {short_head} and held for {hold_mins} minutes. Address the review feedback on branch `{}`",
                        pr.head_ref
                    );
                    reopen_passed_task(agent, client, task, &why).await?;
                    merges.remove(&task.id);
                    return Ok(AdvanceOutcome::Reopened(why));
                }
                Ok(AdvanceOutcome::Deferred {
                    reason: format!("changes requested on {url} at {short_head}"),
                    head_sha,
                })
            }
            ReviewDecision::None | ReviewDecision::Approved => {
                if !pr.billing_refused_checks.is_empty() {
                    let refused = pr.billing_refused_checks.join(", ");
                    let msg = format!(
                        "GitHub held the merge of {url} at commit {short_head} while Actions check(s) {refused} remain refused for billing/budget limits (fallback CI passed); deferring merge without voiding the standing review: pass."
                    );
                    Box::pin(record_billing_refusal_hold_note(
                        agent,
                        client,
                        detail,
                        url,
                        &short_head,
                        "merge_held",
                        &msg,
                    ))
                    .await?;
                    merge.clear_hold();
                    merges.insert(task.id.clone(), merge.clone());
                    return Ok(AdvanceOutcome::Deferred {
                        reason: format!(
                            "merge held by GitHub on billing-refused Actions check(s) ({refused}) at {short_head}; review: pass preserved"
                        ),
                        head_sha,
                    });
                }
                let expired = merge.track_hold(MergeHoldKind::MergeWaits, &pr.head_oid, now);
                merges.insert(task.id.clone(), merge.clone());
                if expired {
                    let why = format!(
                        "GitHub kept holding the merge of {url} at commit {short_head} for {hold_mins} minutes after checks passed. Check the repository's merge rules on branch `{}`",
                        pr.head_ref
                    );
                    reopen_passed_task(agent, client, task, &why).await?;
                    merges.remove(&task.id);
                    return Ok(AdvanceOutcome::Reopened(why));
                }
                Ok(AdvanceOutcome::Deferred {
                    reason: "merge held by repository rules after checks passed".to_owned(),
                    head_sha,
                })
            }
        },
        (MergeState::Clean | MergeState::Waits, false, Checks::Pending) => {
            merge.clear_hold();
            merges.insert(task.id.clone(), merge.clone());
            Ok(AdvanceOutcome::Deferred {
                reason: "checks still pending".to_owned(),
                head_sha,
            })
        }
    }
}

/// Formats the Trail Rule `decision` note written when the dispatcher withdraws a
/// standing `review: pass` and reopens the task for a new worker.
pub(crate) fn reopen_passed_task_note(why: &str) -> String {
    clip_note(format!(
        "decision: review: void. The dispatcher set this task open for a new worker: {why}. Then park the task in review again."
    ))
}

/// Withdraws the pass of `task` and sets it `open`, so a new worker starts.
pub(crate) async fn reopen_passed_task(
    agent: &AgentId,
    client: &Client,
    task: &Task,
    why: &str,
) -> Result<()> {
    let text = reopen_passed_task_note(why);
    add_note(client, &task.id, agent, NoteKind::Decision, text).await?;
    client
        .task_action(&task.id, "release")
        .await
        .with_context(|| format!("setting {} open", task.id))?;
    tracing::info!("{}: set open: {why}", task.id);
    Ok(())
}

/// Formats the Trail Rule `decision` note recorded when the dispatcher skips spawning an LLM
/// review judge for an open pull request whose GitHub merge state is explicitly
/// `CONFLICTING`/`DIRTY`.
pub(crate) fn conflicting_review_note(
    url: &str,
    pr: &PullRequest,
    run_id: Option<&RunId>,
) -> String {
    let short_head: String = pr.head_oid.chars().take(12).collect();
    let base = if pr.base_ref.is_empty() {
        "its base branch".to_owned()
    } else {
        format!("`{}`", pr.base_ref)
    };
    let head_part = if short_head.is_empty() {
        String::new()
    } else {
        format!(" at commit {short_head}")
    };
    let branch_hint = if pr.head_ref.is_empty() {
        String::new()
    } else {
        format!(" on branch `{}`", pr.head_ref)
    };
    let run_part = run_id.map(|id| format!(" (run {id})")).unwrap_or_default();
    clip_note(format!(
        "decision: review: fail (conflict rework){run_part}. Skipped LLM review judge: pull request {url}{head_part} reports CONFLICTING/DIRTY merge state against {base}. Resolve the merge conflict{branch_hint}, push, verify checks, and park the task in review again."
    ))
}

/// Deterministically bounces a task in `review` whose open pull request explicitly reports
/// `CONFLICTING`/`DIRTY` (`MergeState::Conflict`) back to `open` for worker conflict rework,
/// without spawning an LLM review judge.
///
/// Follows the Trail Rule: records a deduplicated `decision: review: fail (conflict rework)`
/// note before reopening the task. Returns `Ok(false)` without acting when the task is no
/// longer in `review`.
pub(crate) async fn reopen_conflicting_review_task(
    agent: &AgentId,
    client: &Client,
    detail: &TaskDetail,
    url: &str,
    pr: &PullRequest,
    run_id: Option<&RunId>,
) -> Result<bool> {
    if detail.task.status != TaskStatus::Review {
        return Ok(false);
    }
    let short_head: String = pr.head_oid.chars().take(12).collect();
    let parked_at = parked_in_review_at(detail);
    let already_noted = detail.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.agent == *agent
            && n.at >= parked_at
            && review_verdict(&n.text) == Some(ReviewVerdict::Fail)
            && n.text.contains(url)
            && (short_head.is_empty() || n.text.contains(&short_head))
    });
    if !already_noted {
        let text = conflicting_review_note(url, pr, run_id);
        add_note(client, &detail.task.id, agent, NoteKind::Decision, text).await?;
    }
    reopen_held_task(client, agent, &detail.task).await?;
    tracing::info!(
        "{}: skipped LLM review judge for conflicting PR {url} ({short_head}) and reopened for conflict rework",
        detail.task.id
    );
    Ok(true)
}

/// Formats the Trail Rule `decision` note recorded when the dispatcher skips spawning an LLM
/// review judge for an open pull request whose checks are explicitly [`Checks::Failed`].
pub(crate) fn failed_checks_review_note(
    url: &str,
    pr: &PullRequest,
    failed_checks: &[String],
    run_id: Option<&RunId>,
) -> String {
    let checks_list = if failed_checks.is_empty() {
        "required CI checks".to_owned()
    } else {
        failed_checks.join(", ")
    };
    let head_part = if pr.head_oid.is_empty() {
        String::new()
    } else {
        format!(" at headRefOid {}", pr.head_oid)
    };
    let branch_hint = if pr.head_ref.is_empty() {
        String::new()
    } else {
        format!(" on branch `{}`", pr.head_ref)
    };
    let run_part = run_id.map(|id| format!(" (run {id})")).unwrap_or_default();
    clip_note(format!(
        "decision: review: fail (failed CI checks){run_part}. Skipped LLM review judge: pull request {url}{head_part} has failing checks ({checks_list}). Fix the failing checks{branch_hint}, push, verify checks pass, and park the task in review again."
    ))
}

/// Deterministically bounces a task in `review` whose open pull request explicitly reports
/// [`Checks::Failed`] back to `open` for worker rework without spawning an LLM review judge.
///
/// Follows the Trail Rule: records a deduplicated `decision: review: fail (failed CI checks)`
/// note citing the failing check names, PR URL, and `headRefOid` before reopening the task.
/// Returns `Ok(false)` without acting when the task is no longer in `review`.
pub(crate) async fn reopen_failed_checks_review_task(
    agent: &AgentId,
    client: &Client,
    detail: &TaskDetail,
    url: &str,
    pr: &PullRequest,
    failed_checks: &[String],
    run_id: Option<&RunId>,
) -> Result<bool> {
    if detail.task.status != TaskStatus::Review {
        return Ok(false);
    }
    let parked_at = parked_in_review_at(detail);
    let already_noted = detail.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.agent == *agent
            && n.at >= parked_at
            && review_verdict(&n.text) == Some(ReviewVerdict::Fail)
            && n.text.contains(url)
            && (pr.head_oid.is_empty() || n.text.contains(&pr.head_oid))
    });
    if !already_noted {
        let text = failed_checks_review_note(url, pr, failed_checks, run_id);
        add_note(client, &detail.task.id, agent, NoteKind::Decision, text).await?;
    }
    reopen_held_task(client, agent, &detail.task).await?;
    let short_head: String = pr.head_oid.chars().take(12).collect();
    tracing::info!(
        "{}: skipped LLM review judge for failed-CI PR {url} ({short_head}: {}) and reopened for rework",
        detail.task.id,
        failed_checks.join(", ")
    );
    Ok(true)
}

/// Maximum total changed lines (`additions + deletions`) eligible for Tier 0 deterministic
/// review auto-pass.
pub(crate) const TIER0_MAX_CHANGED_LINES: usize = 40;

/// Maximum changed files eligible for Tier 0 deterministic review auto-pass.
pub(crate) const TIER0_MAX_CHANGED_FILES: usize = 2;

/// Marker embedded in Trail Rule decision notes written by Tier 0 deterministic auto-pass.
pub(crate) const TIER0_PASS_MARKER: &str = "deterministic fast-path:";

/// Diff summary inputs passed into [`evaluate_tier0_review_fast_path`].
#[derive(Debug, Clone)]
pub(crate) struct Tier0DiffSummary<'a> {
    pub changed_files: &'a [String],
    pub files_truncated: bool,
    pub line_counts: Option<crate::daemon::prepack::DiffLineCounts>,
    pub diff_stat: Option<&'a str>,
    pub head_oid_verified: bool,
}

/// Primary eligibility basis that qualified a PR for Tier 0 deterministic auto-pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Tier0Basis {
    XsSize,
    DocsOnly,
}

impl Tier0Basis {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::XsSize => "xs",
            Self::DocsOnly => "docs-only",
        }
    }
}

/// Verified evidence captured when every strict Tier 0 gate passes simultaneously.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Tier0PassEvidence {
    pub basis: Tier0Basis,
    pub pr_url: String,
    pub head_oid: String,
    pub changed_files: Vec<String>,
    pub additions: usize,
    pub deletions: usize,
    pub passed_checks: Vec<String>,
    pub diff_stat: Option<String>,
}

/// Outcome of evaluating the Tier 0 ($0 deterministic auto-pass) gate set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Tier0Decision {
    Pass(Tier0PassEvidence),
    Skip(&'static str),
}

/// Returns `true` when `notes` contain any finding note (`NoteKind::Finding`) or any prior
/// `review: fail` decision note.
pub(crate) fn has_prior_review_fail_or_finding(notes: &[Note]) -> bool {
    notes.iter().any(|n| {
        n.kind == NoteKind::Finding || decision_review_verdict(n) == Some(ReviewVerdict::Fail)
    })
}

/// Returns `true` when the task's acceptance criteria, body, or notes declare any
/// `after merge:` / `after-merge:` check requirement.
pub(crate) fn has_any_after_merge_requirement(detail: &TaskDetail) -> bool {
    if !after_merge_checks(&detail.task.acceptance).is_empty()
        || !after_merge_checks(&detail.task.body).is_empty()
        || detail
            .notes
            .iter()
            .any(|n| !after_merge_checks(&n.text).is_empty())
    {
        return true;
    }
    let acc_lower = detail.task.acceptance.to_ascii_lowercase();
    acc_lower.contains("after merge") || acc_lower.contains("after-merge")
}

/// Returns `true` when `task.title` marks a `Revisit:` or `climb:` task (with optional
/// leading `Proposal:` prefix).
pub(crate) fn is_revisit_or_climb_task(task: &Task) -> bool {
    let mut title = task.title.trim().to_ascii_lowercase();
    if let Some(rest) = title.strip_prefix("proposal:") {
        title = rest.trim_start().to_owned();
    }
    title.starts_with("revisit:")
        || title.starts_with("climb:")
        || title.starts_with("ui-climb:")
        || title.starts_with("ui climb:")
}

/// Returns `true` when acceptance criteria mention live-host or deploy verification keywords
/// (`ssh`, `deploy`, `install`, `rollout`, `systemd`, `launchd`, `verify on`, etc.) or target
/// any registered fleet device via [`board_proto::targeted_devices_in_checks`] that CI cannot
/// verify deterministically.
pub(crate) fn has_live_host_or_deploy_acceptance(
    acceptance: &str,
    fleet_devices: &[DeviceName],
) -> bool {
    let trimmed = acceptance.trim();
    if trimmed.is_empty() {
        return false;
    }
    let collapsed_ws = trimmed
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    if collapsed_ws.contains("verify on")
        || collapsed_ws.contains("verified on")
        || collapsed_ws.contains("live host")
        || collapsed_ws.contains("live-host")
        || collapsed_ws.contains("smoke test on")
        || collapsed_ws.contains("restart daemon")
        || collapsed_ws.contains("restart service")
    {
        return true;
    }
    if trimmed
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|tok| !tok.is_empty())
        .any(|tok| {
            matches!(
                tok.to_ascii_lowercase().as_str(),
                "ssh"
                    | "deploy"
                    | "deployed"
                    | "deploying"
                    | "deployment"
                    | "redeploy"
                    | "redeployed"
                    | "install"
                    | "installed"
                    | "installing"
                    | "reinstall"
                    | "reinstalled"
                    | "rollout"
                    | "systemd"
                    | "systemctl"
                    | "launchd"
                    | "launchctl"
                    | "launchagent"
            )
        })
    {
        return true;
    }
    !fleet_devices.is_empty()
        && !board_proto::targeted_devices_in_checks(&[trimmed], fleet_devices).is_empty()
}

/// Evaluates whether a pre-merge review meets ALL strict Tier 0 ($0 deterministic auto-pass)
/// gates simultaneously. Fails closed (`Tier0Decision::Skip`) on any missing, truncated,
/// unverified, sensitive, or non-CI-verifiable condition so the PR falls back to LLM review.
pub(crate) fn evaluate_tier0_review_fast_path(
    detail: &TaskDetail,
    board_repos: &[String],
    board_requires: &[String],
    fleet_devices: Option<&[DeviceName]>,
    pr: Option<&PullRequest>,
    diff: &Tier0DiffSummary<'_>,
    dispatch_agent: &AgentId,
) -> Tier0Decision {
    if detail.task.status != TaskStatus::Review {
        return Tier0Decision::Skip("not_in_review");
    }
    if detail.task.owner.as_ref() == Some(dispatch_agent) {
        return Tier0Decision::Skip("self_review_owner");
    }
    if noted_pr_none(detail, board_repos) {
        return Tier0Decision::Skip("pr_none");
    }
    let Some(pr) = pr else {
        return Tier0Decision::Skip("missing_pr");
    };
    if pr.state != PrState::Open {
        return Tier0Decision::Skip("pr_not_open");
    }
    if pr.cross_repository {
        return Tier0Decision::Skip("cross_repository");
    }
    if pr.url.is_empty() || pr.head_oid.is_empty() {
        return Tier0Decision::Skip("missing_head_oid");
    }
    if !board_repos.is_empty()
        && !repo_of(&pr.url).is_some_and(|r| board_repos.iter().any(|k| k.eq_ignore_ascii_case(&r)))
    {
        return Tier0Decision::Skip("pr_repo_unknown");
    }
    if matches!(
        pr.review_decision,
        ReviewDecision::ReviewRequired | ReviewDecision::ChangesRequested
    ) {
        return Tier0Decision::Skip("review_decision_blocked");
    }
    let merge_clean = pr.merge_state == MergeState::Clean
        || (pr.draft && pr.merge_state == MergeState::Waits && pr.draft_mergeable);
    if !merge_clean {
        return Tier0Decision::Skip("merge_state_not_clean");
    }
    // Require real passing CI/CodeQL checks on exact headRefOid — NEVER auto-pass when no
    // checks ran (`passed_checks.is_empty()` / `Checks::None`).
    if pr.checks != Checks::Passed || pr.passed_checks.is_empty() {
        return Tier0Decision::Skip("no_passing_checks");
    }
    if detail.asks.iter().any(|a| a.status == AskStatus::Open) {
        return Tier0Decision::Skip("open_ask");
    }
    if has_prior_review_fail_or_finding(&detail.notes) {
        return Tier0Decision::Skip("prior_fail_or_finding");
    }
    if has_any_after_merge_requirement(detail) {
        return Tier0Decision::Skip("after_merge_check");
    }
    if is_revisit_or_climb_task(&detail.task) {
        return Tier0Decision::Skip("revisit_or_climb");
    }
    if !detail.task.acceptance.trim().is_empty() {
        match fleet_devices {
            Some(devices) => {
                if has_live_host_or_deploy_acceptance(&detail.task.acceptance, devices) {
                    return Tier0Decision::Skip("live_host_acceptance");
                }
            }
            None => {
                return Tier0Decision::Skip(
                    if has_live_host_or_deploy_acceptance(&detail.task.acceptance, &[]) {
                        "live_host_acceptance"
                    } else {
                        "fleet_devices_unavailable"
                    },
                );
            }
        }
    }
    if detail.task.wait_for_device.is_some()
        || board_requires
            .iter()
            .chain(detail.task.requires.iter())
            .any(|r| r.starts_with(board_proto::DEVICE_CAPABILITY_PREFIX))
    {
        return Tier0Decision::Skip("device_targeted");
    }
    if diff.files_truncated || !diff.head_oid_verified {
        return Tier0Decision::Skip("diff_truncated_or_unverified");
    }
    let Some(counts) = diff.line_counts else {
        return Tier0Decision::Skip("diff_empty_or_binary");
    };
    if diff.changed_files.is_empty() {
        return Tier0Decision::Skip("diff_empty_or_binary");
    }
    if diff.changed_files.len() > TIER0_MAX_CHANGED_FILES {
        return Tier0Decision::Skip("too_many_files");
    }
    let total_lines = counts.total();
    if total_lines == 0 {
        return Tier0Decision::Skip("zero_line_diff");
    }
    if total_lines > TIER0_MAX_CHANGED_LINES {
        return Tier0Decision::Skip("too_many_lines");
    }
    if crate::daemon::is_security_sensitive_review(&detail.task, diff.changed_files) {
        return Tier0Decision::Skip("security_sensitive");
    }
    if diff
        .changed_files
        .iter()
        .any(|p| crate::daemon::is_tier0_excluded_path(p))
    {
        return Tier0Decision::Skip("excluded_path");
    }
    let docs_only = diff
        .changed_files
        .iter()
        .all(|p| crate::daemon::is_tier0_doc_path(p));
    let basis = if detail.task.size == Some(TaskSize::Xs) {
        Tier0Basis::XsSize
    } else if docs_only {
        Tier0Basis::DocsOnly
    } else {
        return Tier0Decision::Skip("not_xs_or_docs_only");
    };
    Tier0Decision::Pass(Tier0PassEvidence {
        basis,
        pr_url: pr.url.clone(),
        head_oid: pr.head_oid.clone(),
        changed_files: diff.changed_files.to_vec(),
        additions: counts.additions,
        deletions: counts.deletions,
        passed_checks: pr.passed_checks.clone(),
        diff_stat: diff.diff_stat.map(str::to_owned),
    })
}

fn clip_inline(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let clipped: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{clipped}...")
    } else {
        clipped
    }
}

/// Formats the Trail Rule `decision` note recorded when Tier 0 deterministically passes a
/// trivial `xs` or docs-only PR at $0 without spawning an LLM review judge.
pub(crate) fn tier0_review_pass_note(ev: &Tier0PassEvidence, run_id: Option<&RunId>) -> String {
    let basis = ev.basis.as_str();
    let file_word = if ev.changed_files.len() == 1 {
        "file"
    } else {
        "files"
    };
    let total = ev.additions.saturating_add(ev.deletions);
    let checks_list = clip_inline(&ev.passed_checks.join(", "), 240);
    let run_part = run_id.map(|id| format!(" (run {id})")).unwrap_or_default();
    let mut text = format!(
        "decision: review: pass ({TIER0_PASS_MARKER} {basis}, {} {file_word}, +{}/-{} ({total} lines); green CI: {checks_list}){run_part}.\n\
         pr: {}\n\
         headRefOid: {}\n\
         check: CI ({checks_list}) => 0",
        ev.changed_files.len(),
        ev.additions,
        ev.deletions,
        ev.pr_url,
        ev.head_oid,
    );
    if let Some(stat) = ev
        .diff_stat
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let compact = clip_inline(
            &stat
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .collect::<Vec<_>>()
                .join(" | "),
            360,
        );
        if !compact.is_empty() {
            text.push_str("\ndiff_stat: ");
            text.push_str(&compact);
        }
    }
    clip_note(text)
}

/// Records a deduplicated Trail Rule `decision: review: pass (deterministic fast-path: ...)`
/// note for a Tier 0 auto-passed task in `review`. Returns `Ok(false)` without acting when
/// the task is no longer in `review`.
pub(crate) async fn record_tier0_review_pass(
    agent: &AgentId,
    client: &Client,
    detail: &TaskDetail,
    ev: &Tier0PassEvidence,
    run_id: Option<&RunId>,
) -> Result<bool> {
    if detail.task.status != TaskStatus::Review {
        return Ok(false);
    }
    let parked_at = parked_in_review_at(detail);
    let already_noted = detail.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.agent == *agent
            && n.at >= parked_at
            && review_verdict(&n.text) == Some(ReviewVerdict::Pass)
            && n.text.contains(&ev.pr_url)
            && n.text.contains(&ev.head_oid)
    });
    if !already_noted {
        let text = tier0_review_pass_note(ev, run_id);
        add_note(client, &detail.task.id, agent, NoteKind::Decision, text).await?;
    }
    let short_head: String = ev.head_oid.chars().take(12).collect();
    tracing::info!(
        "{}: Tier 0 deterministic review auto-pass ({}, {} file(s), +{}/-{}, head {short_head}, CI: {})",
        detail.task.id,
        ev.basis.as_str(),
        ev.changed_files.len(),
        ev.additions,
        ev.deletions,
        ev.passed_checks.join(", ")
    );
    Ok(true)
}

/// Records a deduplicated Trail Rule `note` when `advance_pr` defers a passed PR due to a
/// recognized GitHub Actions billing/budget refusal without charging the 30-minute
/// `review: void` hold cap.
async fn record_billing_refusal_hold_note(
    agent: &AgentId,
    client: &Client,
    detail: &TaskDetail,
    url: &str,
    short_head: &str,
    kind_tag: &str,
    message: &str,
) -> Result<()> {
    let parked_at = parked_in_review_at(detail);
    let tag_marker = format!("[{kind_tag}]");
    let already_noted = detail.notes.iter().any(|n| {
        n.kind == NoteKind::Note
            && n.at >= parked_at
            && n.text.starts_with(BILLING_REFUSAL_HOLD_NOTE_PREFIX)
            && n.text.contains(url)
            && n.text.contains(short_head)
            && n.text.contains(&tag_marker)
    });
    if !already_noted {
        let text = clip_note(format!(
            "{BILLING_REFUSAL_HOLD_NOTE_PREFIX} {tag_marker} {message}"
        ));
        add_note(client, &detail.task.id, agent, NoteKind::Note, text).await?;
    }
    tracing::info!("{}: {message}", detail.task.id);
    Ok(())
}

/// Verified git proof that `new_head` advanced from `old_head` solely via clean mechanical
/// merge commits from `origin/<base_ref>` with identical canonical `git patch-id --stable`
/// and exact `git merge-tree --write-tree` tree equality.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PatchIdMatch {
    pub old_head: String,
    pub new_head: String,
    pub patch_id: String,
    pub merge_commits: usize,
}

/// Result of verifying clean base-merge `patch-id` equivalence between two PR head commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PatchIdCarryoverCheck {
    Equivalent(PatchIdMatch),
    Skip(&'static str),
}

/// Verified evidence for carrying forward a prior `review: pass` at $0 after clean mechanical
/// base merges with identical `git patch-id --stable` and exact merge-tree matches.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PatchIdCarryoverEvidence {
    pub pr_url: String,
    pub prior_pass_note_id: i64,
    pub prior_pass_agent: AgentId,
    pub old_head: String,
    pub new_head: String,
    pub patch_id: String,
    pub merge_commits: usize,
    pub passed_checks: Vec<String>,
    pub prior_checks: Vec<NewEvidence>,
    pub after_merge: Vec<String>,
}

/// Decision of [`evaluate_patch_id_review_carryover`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PatchIdCarryoverDecision {
    CarryForward(PatchIdCarryoverEvidence),
    Skip(&'static str),
}

fn is_safe_git_ref_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('-')
        && !name.contains("..")
        && !name.contains('\0')
        && !name.chars().any(char::is_whitespace)
}

async fn run_readonly_git(git_dir: &Path, args: &[&str]) -> Option<std::process::Output> {
    let fut = tokio::process::Command::new("git")
        .current_dir(git_dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .output();
    tokio::time::timeout(PATCH_ID_GIT_TIMEOUT, fut)
        .await
        .ok()?
        .ok()
}

async fn git_rev_parse_object(git_dir: &Path, rev: &str, kind: &str) -> Option<String> {
    let arg = format!("{rev}^{{{kind}}}");
    let out = run_readonly_git(git_dir, &["rev-parse", "--verify", "--quiet", &arg]).await?;
    if !out.status.success() {
        return None;
    }
    let sha = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    if sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(sha.to_ascii_lowercase())
    } else {
        None
    }
}

async fn git_rev_parse_commit(git_dir: &Path, rev: &str) -> Option<String> {
    git_rev_parse_object(git_dir, rev, "commit").await
}

async fn git_rev_parse_tree(git_dir: &Path, rev: &str) -> Option<String> {
    git_rev_parse_object(git_dir, rev, "tree").await
}

async fn git_objects_dir(git_dir: &Path) -> Option<String> {
    let out = run_readonly_git(
        git_dir,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--git-path",
            "objects",
        ],
    )
    .await?;
    if !out.status.success() {
        return None;
    }
    let path = std::str::from_utf8(&out.stdout)
        .ok()?
        .trim_end_matches(['\r', '\n']);
    if path.is_empty() {
        None
    } else {
        Some(path.to_owned())
    }
}

fn format_git_alternate_object_directories(primary: &str, existing: Option<&str>) -> String {
    let sep = if cfg!(windows) { ';' } else { ':' };
    let formatted = if primary.contains(sep) || primary.contains('"') || primary.contains('\\') {
        let escaped = primary.replace('\\', "\\\\").replace('"', "\\\"");
        format!("\"{escaped}\"")
    } else {
        primary.to_owned()
    };
    match existing {
        Some(prev) if !prev.is_empty() => format!("{formatted}{sep}{prev}"),
        _ => formatted,
    }
}

/// Temporary `GIT_OBJECT_DIRECTORY` so `git merge-tree --write-tree` stays strictly read-only
/// on the target repository and cleans up any synthesized tree/blob objects on drop.
struct ScratchGitObjectDir(std::path::PathBuf);

impl ScratchGitObjectDir {
    fn create() -> Option<Self> {
        let base = std::env::temp_dir();
        let pid = std::process::id();
        for _ in 0..16 {
            let path = base.join(format!(
                "agent-board-merge-tree-{pid}-{:016x}",
                rand::random::<u64>()
            ));
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt as _;
                builder.mode(0o700);
            }
            match builder.create(&path) {
                Ok(()) => return Some(Self(path)),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(_) => return None,
            }
        }
        None
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScratchGitObjectDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn git_mechanical_merge_tree(
    git_dir: &Path,
    scratch_objects: &Path,
    alternates: &str,
    p1: &str,
    p2: &str,
) -> std::result::Result<String, &'static str> {
    let Some(p1) = normalize_hex_sha(p1) else {
        return Err("merge_tree_invalid_parent");
    };
    let Some(p2) = normalize_hex_sha(p2) else {
        return Err("merge_tree_invalid_parent");
    };
    let fut = tokio::process::Command::new("git")
        .current_dir(git_dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_OBJECT_DIRECTORY", scratch_objects)
        .env("GIT_ALTERNATE_OBJECT_DIRECTORIES", alternates)
        .args(["merge-tree", "--write-tree", "--no-messages", p1, p2])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .output();
    let out = tokio::time::timeout(PATCH_ID_GIT_TIMEOUT, fut)
        .await
        .ok()
        .and_then(std::result::Result::ok)
        .ok_or("merge_tree_failed")?;
    if !out.status.success() {
        return if out.status.code() == Some(1) {
            Err("merge_tree_conflict")
        } else {
            Err("merge_tree_failed")
        };
    }
    let stdout = std::str::from_utf8(&out.stdout).map_err(|_| "merge_tree_invalid_output")?;
    let lines: Vec<&str> = stdout
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    if lines.len() != 1 {
        return Err("merge_tree_invalid_output");
    }
    let tree = lines[0];
    if tree.len() == 40 && tree.bytes().all(|b| b.is_ascii_hexdigit()) {
        Ok(tree.to_ascii_lowercase())
    } else {
        Err("merge_tree_invalid_output")
    }
}

async fn git_is_ancestor(git_dir: &Path, ancestor: &str, descendant: &str) -> bool {
    run_readonly_git(
        git_dir,
        &["merge-base", "--is-ancestor", ancestor, descendant],
    )
    .await
    .is_some_and(|out| out.status.success())
}

async fn git_unique_merge_base(git_dir: &Path, a: &str, b: &str) -> Option<String> {
    let out = run_readonly_git(git_dir, &["merge-base", "--all", a, b]).await?;
    if !out.status.success() {
        return None;
    }
    let lines: Vec<&str> = std::str::from_utf8(&out.stdout)
        .ok()?
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    if lines.len() != 1 {
        return None;
    }
    let sha = lines[0];
    if sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(sha.to_ascii_lowercase())
    } else {
        None
    }
}

async fn compute_git_patch_id(git_dir: &Path, base: &str, head: &str) -> Option<String> {
    use tokio::io::AsyncWriteExt as _;

    let diff_out = run_readonly_git(
        git_dir,
        &[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--binary",
            base,
            head,
        ],
    )
    .await?;
    if !diff_out.status.success() || diff_out.stdout.is_empty() {
        return None;
    }
    let mut child = tokio::process::Command::new("git")
        .current_dir(git_dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .args(["patch-id", "--stable"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .ok()?;
    let mut stdin = child.stdin.take()?;
    let diff_bytes = diff_out.stdout;
    let io_fut = async move {
        let write_fut = async move {
            let res = stdin.write_all(&diff_bytes).await;
            let _ = stdin.shutdown().await;
            drop(stdin);
            res
        };
        let (write_res, out_res) = tokio::join!(write_fut, child.wait_with_output());
        (write_res, out_res)
    };
    let (write_res, out_res) = tokio::time::timeout(PATCH_ID_GIT_TIMEOUT, io_fut)
        .await
        .ok()?;
    write_res.ok()?;
    let out = out_res.ok()?;
    if !out.status.success() {
        return None;
    }
    let stdout = std::str::from_utf8(&out.stdout).ok()?;
    let token = stdout.split_whitespace().next()?;
    if token.len() == 40 && token.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(token.to_ascii_lowercase())
    } else {
        None
    }
}

/// Deterministically verifies in git (read-only) that `new_head` advanced from `old_head`
/// solely through mechanical clean merge commits from `origin/<base_ref>` with identical
/// non-empty canonical `git patch-id --stable` and exact tree equality (preserving whitespace):
/// (a) `old_head` is a strict ancestor of `new_head`,
/// (b) every commit on `--ancestry-path old_head..new_head` is a 2-parent merge commit whose
///     first parent stays on the PR chain and whose second parent is an ancestor of
///     `origin/<base_ref>` (zero new non-merge commits or foreign-branch merges),
/// (c) `git diff <base1> <old_head> | git patch-id --stable` equals
///     `git diff <base2> <new_head> | git patch-id --stable` (both non-empty and identical), and
/// (d) each merge commit's tree OID matches the clean mechanical
///     `git merge-tree --write-tree --no-messages <p1> <p2>` result (computed into an isolated
///     temporary `GIT_OBJECT_DIRECTORY` so the repository stays read-only), rejecting any
///     conflict resolution or whitespace/indentation/mode/content edits that `git patch-id`
///     would ignore.
pub(crate) async fn verify_clean_rebase_patch_id(
    git_dir: &Path,
    base_ref: &str,
    old_head: &str,
    new_head: &str,
) -> PatchIdCarryoverCheck {
    if !is_safe_git_ref_name(base_ref) {
        return PatchIdCarryoverCheck::Skip("invalid_base_ref");
    }
    let Some(old_sha_in) = normalize_hex_sha(old_head) else {
        return PatchIdCarryoverCheck::Skip("invalid_old_head");
    };
    let Some(new_sha_in) = normalize_hex_sha(new_head) else {
        return PatchIdCarryoverCheck::Skip("invalid_new_head");
    };
    let Some(h1) = git_rev_parse_commit(git_dir, old_sha_in).await else {
        return PatchIdCarryoverCheck::Skip("old_head_not_found");
    };
    let Some(h2) = git_rev_parse_commit(git_dir, new_sha_in).await else {
        return PatchIdCarryoverCheck::Skip("new_head_not_found");
    };
    if h1 == h2 {
        return PatchIdCarryoverCheck::Skip("same_head");
    }
    let base_remote = format!("refs/remotes/origin/{base_ref}");
    let Some(base_tip) = git_rev_parse_commit(git_dir, &base_remote).await else {
        return PatchIdCarryoverCheck::Skip("base_ref_not_found");
    };
    // (a) H1 must be a strict ancestor of H2.
    if !git_is_ancestor(git_dir, &h1, &h2).await {
        return PatchIdCarryoverCheck::Skip("old_head_not_ancestor");
    }
    // (b) Every commit on the ancestry path from H1 to H2 must be a clean 2-parent merge
    //     commit from origin/<base_ref> (zero new non-merge commits on the PR branch).
    let range = format!("{h1}..{h2}");
    let Some(rev_out) = run_readonly_git(
        git_dir,
        &["rev-list", "--parents", "--ancestry-path", &range],
    )
    .await
    else {
        return PatchIdCarryoverCheck::Skip("rev_list_failed");
    };
    if !rev_out.status.success() {
        return PatchIdCarryoverCheck::Skip("rev_list_failed");
    }
    let Ok(rev_text) = std::str::from_utf8(&rev_out.stdout) else {
        return PatchIdCarryoverCheck::Skip("rev_list_utf8");
    };
    let mut commits: Vec<(String, Vec<String>)> = Vec::new();
    for line in rev_text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let mut parts = line.split_whitespace();
        let Some(sha) = parts.next() else {
            continue;
        };
        let parents: Vec<String> = parts.map(|p| p.to_ascii_lowercase()).collect();
        commits.push((sha.to_ascii_lowercase(), parents));
    }
    if commits.is_empty() {
        return PatchIdCarryoverCheck::Skip("empty_ancestry_path");
    }
    let mut chain_set: HashSet<&str> = HashSet::with_capacity(commits.len() + 1);
    chain_set.insert(h1.as_str());
    for (sha, _) in &commits {
        chain_set.insert(sha.as_str());
    }
    for (_, parents) in &commits {
        if parents.len() != 2 {
            return PatchIdCarryoverCheck::Skip("non_merge_commit_in_range");
        }
        let p1 = &parents[0];
        let p2 = &parents[1];
        if !chain_set.contains(p1.as_str()) || chain_set.contains(p2.as_str()) {
            return PatchIdCarryoverCheck::Skip("unexpected_merge_parents");
        }
        if !git_is_ancestor(git_dir, p2, &base_tip).await {
            return PatchIdCarryoverCheck::Skip("merge_parent_not_from_base");
        }
    }
    // (c) Canonical patch equivalence via `git patch-id --stable`.
    let Some(base1) = git_unique_merge_base(git_dir, &base_tip, &h1).await else {
        return PatchIdCarryoverCheck::Skip("ambiguous_or_missing_base1");
    };
    let Some(base2) = git_unique_merge_base(git_dir, &base_tip, &h2).await else {
        return PatchIdCarryoverCheck::Skip("ambiguous_or_missing_base2");
    };
    if base1 == h1 || base2 == h2 {
        return PatchIdCarryoverCheck::Skip("empty_diff_against_base");
    }
    let Some(patch_id_1) = Box::pin(compute_git_patch_id(git_dir, &base1, &h1)).await else {
        return PatchIdCarryoverCheck::Skip("empty_or_invalid_patch_id_old");
    };
    let Some(patch_id_2) = Box::pin(compute_git_patch_id(git_dir, &base2, &h2)).await else {
        return PatchIdCarryoverCheck::Skip("empty_or_invalid_patch_id_new");
    };
    if patch_id_1 != patch_id_2 {
        return PatchIdCarryoverCheck::Skip("patch_id_mismatch");
    }
    // (d) Exact mechanical merge-tree check for every merge commit in the ancestry path.
    //     `git patch-id --stable` strips all whitespace, so semantic edits (Python/YAML
    //     indentation, string-literal whitespace, etc.) would collide without this tree check.
    let Some(repo_objects) = git_objects_dir(git_dir).await else {
        return PatchIdCarryoverCheck::Skip("merge_tree_objects_dir_failed");
    };
    let Some(scratch_objects) = ScratchGitObjectDir::create() else {
        return PatchIdCarryoverCheck::Skip("merge_tree_scratch_failed");
    };
    let existing_alternates = std::env::var("GIT_ALTERNATE_OBJECT_DIRECTORIES").ok();
    let alternates =
        format_git_alternate_object_directories(&repo_objects, existing_alternates.as_deref());
    for (sha, parents) in &commits {
        let Some(actual_tree) = git_rev_parse_tree(git_dir, sha).await else {
            return PatchIdCarryoverCheck::Skip("merge_tree_actual_failed");
        };
        let expected_tree = match git_mechanical_merge_tree(
            git_dir,
            scratch_objects.path(),
            &alternates,
            &parents[0],
            &parents[1],
        )
        .await
        {
            Ok(tree) => tree,
            Err(why) => return PatchIdCarryoverCheck::Skip(why),
        };
        if actual_tree != expected_tree {
            return PatchIdCarryoverCheck::Skip("merge_tree_mismatch");
        }
    }
    PatchIdCarryoverCheck::Equivalent(PatchIdMatch {
        old_head: h1,
        new_head: h2,
        patch_id: patch_id_2,
        merge_commits: commits.len(),
    })
}

/// Whether two head SHAs on a shared PR match directly or are proven equivalent across clean
/// base merges via `verify_clean_rebase_patch_id`.
async fn shared_heads_match_or_clean_rebase(
    git_dir: Option<&Path>,
    base_ref: &str,
    head_a: &str,
    head_b: &str,
) -> bool {
    if same_head_sha(head_a, head_b) {
        return true;
    }
    let Some(dir) = git_dir else {
        return false;
    };
    if base_ref.is_empty() {
        return false;
    }
    if let PatchIdCarryoverCheck::Equivalent(matched) =
        verify_clean_rebase_patch_id(dir, base_ref, head_a, head_b).await
    {
        tracing::info!(
            "shared PR merge gate: head {} -> {} verified equivalent via clean base merge (patch-id {})",
            matched.old_head,
            matched.new_head,
            matched.patch_id
        );
        return true;
    }
    if let PatchIdCarryoverCheck::Equivalent(matched) =
        verify_clean_rebase_patch_id(dir, base_ref, head_b, head_a).await
    {
        tracing::info!(
            "shared PR merge gate: head {} -> {} verified equivalent via clean base merge (patch-id {})",
            matched.old_head,
            matched.new_head,
            matched.patch_id
        );
        return true;
    }
    false
}

/// Finds the latest prior authorized `review: pass` decision note for `pr_url` that has not
/// been superseded by a `review: fail`, human-ask reopen, or non-dispatcher finding.
fn find_prior_authorized_review_pass<'a>(
    detail: &'a TaskDetail,
    review_runs: &[board_proto::Run],
    board_repos: &[String],
    pr_url: &str,
) -> std::result::Result<(&'a Note, String), &'static str> {
    let norm_pr_url = pull_request_url(pr_url).unwrap_or_else(|| pr_url.to_owned());
    for note in detail.notes.iter().rev() {
        let Some(verdict) = decision_review_verdict(note) else {
            continue;
        };
        match verdict {
            ReviewVerdict::Fail => return Err("prior_review_fail_after_pass"),
            ReviewVerdict::Void => {
                if note.text.contains("The user answered ask #") {
                    return Err("reopened_by_human_ask");
                }
                continue;
            }
            ReviewVerdict::Pass => {
                if detail.task.owner.as_ref() == Some(&note.agent) {
                    return Err("self_review_prior_pass");
                }
                let by_managed_run = review_runs.iter().any(|r| {
                    r.origin == RunOrigin::Managed
                        && r.kind == RunKind::Review
                        && r.task_id.as_ref() == Some(&detail.task.id)
                        && r.agent_id.as_ref() == Some(&note.agent)
                        && r.state != RunState::Queued
                        && (r.state != RunState::Cancelled || r.started_at.is_some())
                });
                let suffix = format!("(agent {})", note.agent);
                let by_legacy_judge = detail.notes.iter().any(|n| {
                    n.agent.source() == AgentSource::Dispatch
                        && n.text.starts_with(JUDGE_NOTE)
                        && n.text.ends_with(&suffix)
                });
                if !by_managed_run && !by_legacy_judge {
                    return Err("unauthorized_prior_pass");
                }
                if detail.notes.iter().any(|later| {
                    later.id > note.id
                        && later.kind == NoteKind::Finding
                        && later.agent.source() != AgentSource::Dispatch
                }) {
                    return Err("finding_after_prior_pass");
                }
                if has_after_merge_ready_note_after(detail, note.id) {
                    return Err("already_merged_prior_pass");
                }
                let Some(old_head) = passed_head(note) else {
                    return Err("prior_pass_missing_head");
                };
                match passed_pr(detail, note, board_repos) {
                    PassedPr::Url(u) if u.eq_ignore_ascii_case(&norm_pr_url) => {
                        return Ok((note, old_head));
                    }
                    _ => return Err("prior_pass_pr_mismatch"),
                }
            }
        }
    }
    Err("no_prior_pass")
}

/// Evaluates whether a pre-merge review for a task with a prior authorized `review: pass` on
/// head `H1` can carry forward `review: pass` at $0 onto head `H2` after clean mechanical
/// merges from `origin/<base_ref>` with identical `git patch-id --stable`, exact merge-tree
/// equality, and passing CI on `H2`.
pub(crate) async fn evaluate_patch_id_review_carryover(
    detail: &TaskDetail,
    review_runs: &[board_proto::Run],
    board_repos: &[String],
    pr: Option<&PullRequest>,
    git_dir: &Path,
    dispatch_agent: &AgentId,
) -> PatchIdCarryoverDecision {
    if detail.task.status != TaskStatus::Review {
        return PatchIdCarryoverDecision::Skip("not_in_review");
    }
    if detail.task.owner.as_ref() == Some(dispatch_agent) {
        return PatchIdCarryoverDecision::Skip("self_review_owner");
    }
    if noted_pr_none(detail, board_repos) {
        return PatchIdCarryoverDecision::Skip("pr_none");
    }
    let Some(pr) = pr else {
        return PatchIdCarryoverDecision::Skip("missing_pr");
    };
    if pr.state != PrState::Open {
        return PatchIdCarryoverDecision::Skip("pr_not_open");
    }
    if pr.cross_repository {
        return PatchIdCarryoverDecision::Skip("cross_repository");
    }
    if pr.url.is_empty() || pr.head_oid.is_empty() || pr.base_ref.is_empty() {
        return PatchIdCarryoverDecision::Skip("missing_pr_refs");
    }
    if !board_repos.is_empty()
        && !repo_of(&pr.url).is_some_and(|r| board_repos.iter().any(|k| k.eq_ignore_ascii_case(&r)))
    {
        return PatchIdCarryoverDecision::Skip("pr_repo_unknown");
    }
    if matches!(
        pr.review_decision,
        ReviewDecision::ReviewRequired | ReviewDecision::ChangesRequested
    ) {
        return PatchIdCarryoverDecision::Skip("review_decision_blocked");
    }
    let merge_clean = pr.merge_state == MergeState::Clean
        || (pr.draft && pr.merge_state == MergeState::Waits && pr.draft_mergeable);
    if !merge_clean {
        return PatchIdCarryoverDecision::Skip("merge_state_not_clean");
    }
    if pr.checks != Checks::Passed {
        return PatchIdCarryoverDecision::Skip("checks_not_passed");
    }
    if detail.asks.iter().any(|a| a.status == AskStatus::Open) {
        return PatchIdCarryoverDecision::Skip("open_ask");
    }
    let (prior_pass, old_head) =
        match find_prior_authorized_review_pass(detail, review_runs, board_repos, &pr.url) {
            Ok(found) => found,
            Err(why) => return PatchIdCarryoverDecision::Skip(why),
        };
    let matched =
        match verify_clean_rebase_patch_id(git_dir, &pr.base_ref, &old_head, &pr.head_oid).await {
            PatchIdCarryoverCheck::Equivalent(m) => m,
            PatchIdCarryoverCheck::Skip(why) => return PatchIdCarryoverDecision::Skip(why),
        };
    PatchIdCarryoverDecision::CarryForward(PatchIdCarryoverEvidence {
        pr_url: pr.url.clone(),
        prior_pass_note_id: prior_pass.id,
        prior_pass_agent: prior_pass.agent.clone(),
        old_head: matched.old_head,
        new_head: matched.new_head,
        patch_id: matched.patch_id,
        merge_commits: matched.merge_commits,
        passed_checks: pr.passed_checks.clone(),
        prior_checks: passed_checks(&prior_pass.text),
        after_merge: after_merge_checks(&prior_pass.text),
    })
}

/// Formats the Trail Rule `decision: review: pass` note recorded when a clean base merge
/// carries forward a prior `review: pass` at $0 via identical `git patch-id --stable`,
/// preserving any `after merge:` lines from the original pass.
pub(crate) fn patch_id_review_carryover_note(
    ev: &PatchIdCarryoverEvidence,
    run_id: Option<&RunId>,
) -> String {
    let short_old: String = ev.old_head.chars().take(12).collect();
    let short_new: String = ev.new_head.chars().take(12).collect();
    let merge_word = if ev.merge_commits == 1 {
        "merge commit"
    } else {
        "merge commits"
    };
    let ci_desc = if ev.passed_checks.is_empty() {
        "CI passed".to_owned()
    } else {
        format!(
            "green CI: {}",
            clip_inline(&ev.passed_checks.join(", "), 240)
        )
    };
    let run_part = run_id.map(|id| format!(" (run {id})")).unwrap_or_default();
    let mut text = format!(
        "decision: review: pass ({PATCH_ID_CARRYOVER_MARKER} {} clean base {merge_word} from {short_old} to {short_new}, identical git patch-id {}; carried forward from pass #{} by {}; {ci_desc}){run_part}.\n\
         pr: {}\n\
         prior_head: {}\n\
         headRefOid: {}\n\
         patch_id: {}",
        ev.merge_commits,
        ev.patch_id,
        ev.prior_pass_note_id,
        ev.prior_pass_agent,
        ev.pr_url,
        ev.old_head,
        ev.new_head,
        ev.patch_id,
    );
    if !ev.passed_checks.is_empty() {
        let checks_list = clip_inline(&ev.passed_checks.join(", "), 240);
        text.push_str(&format!("\ncheck: CI ({checks_list}) => 0"));
    }
    for check in &ev.prior_checks {
        if check.value.starts_with("CI (") {
            continue;
        }
        let exit_code = check.exit_code.unwrap_or(0);
        text.push_str(&format!("\ncheck: {} => {exit_code}", check.value));
    }
    for am in &ev.after_merge {
        text.push_str(&format!("\nafter merge: {am}"));
    }
    clip_note(text)
}

/// Records a deduplicated Trail Rule `decision: review: pass (patch-id carryover: ...)` note
/// for a task in `review`. Returns `Ok(false)` without acting when the task is no longer in
/// `review`.
pub(crate) async fn record_patch_id_review_carryover(
    agent: &AgentId,
    client: &Client,
    detail: &TaskDetail,
    ev: &PatchIdCarryoverEvidence,
    run_id: Option<&RunId>,
) -> Result<bool> {
    if detail.task.status != TaskStatus::Review {
        return Ok(false);
    }
    let parked_at = parked_in_review_at(detail);
    let already_noted = detail.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.agent == *agent
            && n.at >= parked_at
            && review_verdict(&n.text) == Some(ReviewVerdict::Pass)
            && n.text.contains(PATCH_ID_CARRYOVER_MARKER)
            && n.text.contains(&ev.pr_url)
            && n.text.contains(&ev.new_head)
            && n.text.contains(&ev.patch_id)
    });
    if !already_noted {
        let text = patch_id_review_carryover_note(ev, run_id);
        add_note(client, &detail.task.id, agent, NoteKind::Decision, text).await?;
    }
    let short_old: String = ev.old_head.chars().take(12).collect();
    let short_new: String = ev.new_head.chars().take(12).collect();
    tracing::info!(
        "{}: carried forward review: pass #{} at $0 via patch-id {} ({short_old} -> {short_new}, {} clean base merge(s), {} after-merge check(s))",
        detail.task.id,
        ev.prior_pass_note_id,
        ev.patch_id,
        ev.merge_commits,
        ev.after_merge.len(),
    );
    Ok(true)
}

/// Creates (or reuses an existing open) action ask waking the user for a required human
/// review, then moves `task` from `review` to `blocked` naming that ask.
async fn ask_for_human_review(
    agent: &AgentId,
    client: &Client,
    task: &Task,
    url: &str,
    short_head: &str,
) -> Result<(i64, String)> {
    let existing = match client.asks(Some("open"), Some(&task.board), None).await {
        Ok(asks) => asks
            .into_iter()
            .find(|a| {
                a.task.as_ref() == Some(&task.id)
                    && a.agent.source() == AgentSource::Dispatch
                    && a.question.contains(url)
            })
            .map(|a| a.id),
        Err(err) => {
            tracing::debug!(
                "checking open asks on {} before asking for review: {err:#}",
                task.board
            );
            None
        }
    };
    let ask_id = match existing {
        Some(id) => id,
        None => {
            let mins = PR_HOLD_WAIT.num_minutes();
            let question = format!(
                "PR {url} for {} passed review and all checks at commit {short_head}, and has been waiting at least {mins} minutes for a required human review.\n\n\
                 Why it waits on you: Reason: only-me (only a human reviewer can approve the PR on GitHub).\n\n\
                 Options:\n\
                 - Approved — resume merge (Recommended): approve or merge {url} on GitHub, then choose this to return {} to review.\n\
                 - Reopen for a worker: void the review pass and set {} open for a new worker.",
                task.id, task.id, task.id
            );
            let created = client
                .create_ask(&CreateAsk {
                    agent: agent.clone(),
                    board: task.board.clone(),
                    task: Some(task.id.clone()),
                    kind: AskKind::Action,
                    question,
                    options: vec![
                        "Approved — resume merge".to_owned(),
                        "Reopen for a worker".to_owned(),
                    ],
                    change: None,
                    task_change: None,
                })
                .await
                .with_context(|| format!("asking the user to review {url} for {}", task.id))?;
            created.ask.id
        }
    };
    let reason =
        format!("waiting on ask #{ask_id}: required human review on {url} at {short_head}");
    client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: Some(agent.clone().into()),
                version: task.version,
                status: Some(TaskStatus::Blocked),
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: Some(reason.clone()),
                auto: None,
                not_before: None,
                rank: None,
                owner: None,
                reason: None,
                repo: None,
                weight: None,
                resource_units: None,
                requires: None,
                tolerations: None,
                conflict_keys: None,
                affinity: None,
                preferred_runner: None,
                size: None,
                cooled: None,
                before: None,
                after: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
                parent: None,
            },
        )
        .await
        .with_context(|| format!("blocking {} on ask #{ask_id}", task.id))?;
    tracing::info!(
        "{}: blocked on ask #{ask_id} for required human review on {url}",
        task.id
    );
    Ok((ask_id, reason))
}

/// Prefix for the deduplicated finding note posted when a standing `review: pass` note names
/// an unclear or foreign PR URL.
pub(crate) const UNCLEAR_PR_NOTE_PREFIX: &str = "finding: merge skipped (unclear pr:";

/// Creates (or reuses an existing open) action ask waking the user when a standing
/// `review: pass` still names an unclear or out-of-board PR URL after an automatic re-review,
/// then moves `task` from `review` to `blocked` naming that ask so it never strands in
/// `review` or loops review judges indefinitely.
pub(crate) async fn ask_for_unclear_pr(
    agent: &AgentId,
    client: &Client,
    board: &Board,
    task: &Task,
    why: &str,
) -> Result<(i64, String)> {
    let existing = match client.asks(Some("open"), Some(&task.board), None).await {
        Ok(asks) => asks
            .into_iter()
            .find(|a| {
                a.task.as_ref() == Some(&task.id)
                    && a.agent.source() == AgentSource::Dispatch
                    && (a.question.contains(why) || a.question.contains("unclear PR"))
            })
            .map(|a| a.id),
        Err(err) => {
            tracing::debug!(
                "checking open asks on {} before asking about unclear PR: {err:#}",
                task.board
            );
            None
        }
    };
    let ask_id = match existing {
        Some(id) => id,
        None => {
            let repos_summary = if board.repos.is_empty() {
                "(none configured)".to_owned()
            } else {
                board.repos.join(", ")
            };
            let question = format!(
                "Merge skipped for {} because its standing `review: pass` still names an unclear \
                 PR ({why}) even after an automatic re-review.\n\
                 Board `{}` configured repositories: {repos_summary}.\n\n\
                 Why it waits on you: Reason: only-me (the dispatcher refuses to auto-merge PRs \
                 outside the board's configured repositories; only you can add the repository to \
                 `{}`, merge/close the outside PR directly, or pick the next step).\n\n\
                 Options:\n\
                 - Retry merge — fixed board repos or PR (Recommended): after adding the repo to \
                 `{}` (or fixing the PR), return {} to review and retry the merge.\n\
                 - Re-run review judge: void this pass in place and run another review judge on {}.\n\
                 - Reopen for a worker: void the review pass and set {} open for a new worker.",
                task.id, board.slug, board.slug, board.slug, task.id, task.id, task.id
            );
            let created = client
                .create_ask(&CreateAsk {
                    agent: agent.clone(),
                    board: task.board.clone(),
                    task: Some(task.id.clone()),
                    kind: AskKind::Action,
                    question,
                    options: vec![
                        "Retry merge — fixed board repos or PR".to_owned(),
                        "Re-run review judge".to_owned(),
                        "Reopen for a worker".to_owned(),
                    ],
                    change: None,
                    task_change: None,
                })
                .await
                .with_context(|| format!("asking the user about unclear PR for {}", task.id))?;
            created.ask.id
        }
    };
    let reason = clip_note(format!("waiting on ask #{ask_id}: unclear PR ({why})"));
    client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: Some(agent.clone().into()),
                version: task.version,
                status: Some(TaskStatus::Blocked),
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: Some(reason.clone()),
                auto: None,
                not_before: None,
                rank: None,
                owner: None,
                reason: None,
                repo: None,
                weight: None,
                resource_units: None,
                requires: None,
                tolerations: None,
                conflict_keys: None,
                affinity: None,
                preferred_runner: None,
                size: None,
                cooled: None,
                before: None,
                after: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
                parent: None,
            },
        )
        .await
        .with_context(|| format!("blocking {} on ask #{ask_id} for unclear PR", task.id))?;
    tracing::info!(
        "{}: blocked on ask #{ask_id} after repeated unclear PR ({why})",
        task.id
    );
    Ok((ask_id, reason))
}

/// Handles an answered `dispatch:*` human-review or unclear-PR ask on `task`, shared by both
/// pull-mode [`crate::deterministic_runner::DeterministicRunner`] and legacy [`Daemon`].
///
/// Acts only when `task` is still `blocked` on `ask #<ask_id>:` and has no other open ask.
/// Records the decision note first (unless `noted` is already true), then moves the task
/// via `update_task` to `open` (when reopening or when unowned) or back to `review` (either
/// preserving the standing `review: pass` for merge retry, or voiding it in place for a fresh
/// review judge when the answer requests re-running review).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_dispatch_ask_answer(
    client: &Client,
    agent: &AgentId,
    task: &Task,
    ask_id: i64,
    asker_id: &AgentId,
    answer: &str,
    noted: &mut bool,
) -> Result<DispatchAskOutcome> {
    let reason_marker = format!("ask #{ask_id}:");
    let blocked_on_this_ask = task.status == TaskStatus::Blocked
        && task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| r.contains(&reason_marker));
    if !blocked_on_this_ask {
        return Ok(DispatchAskOutcome::Noop(format!(
            "{} is no longer blocked on ask #{ask_id}",
            task.id
        )));
    }
    if let Ok(open_asks) = client.asks(Some("open"), Some(&task.board), None).await
        && open_asks.iter().any(|a| a.task.as_ref() == Some(&task.id))
    {
        return Ok(DispatchAskOutcome::Noop(format!(
            "{} still has another open ask",
            task.id
        )));
    }
    let reopen_for_worker = answer_requests_reopen(answer) || task.owner.is_none();
    let rereview = !reopen_for_worker && answer_requests_rereview(answer);
    if !*noted {
        let text = if reopen_for_worker {
            clip_note(format!(
                "decision: review: void. The user answered ask #{ask_id} from {asker_id}: {answer}. Setting task open for a new worker."
            ))
        } else if rereview {
            clip_note(format!(
                "{REVIEW_VOID_REREVIEW_PREFIX} The user answered ask #{ask_id} from {asker_id}: {answer}. Returning task to review for a fresh review judge."
            ))
        } else {
            clip_note(format!(
                "decision: the user answered ask #{ask_id} from {asker_id}: {answer}"
            ))
        };
        add_note(client, &task.id, agent, NoteKind::Decision, text).await?;
        *noted = true;
    }
    let target_status = if reopen_for_worker {
        TaskStatus::Open
    } else {
        TaskStatus::Review
    };
    client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: Some(agent.clone().into()),
                version: task.version,
                status: Some(target_status),
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: None,
                auto: None,
                not_before: None,
                rank: None,
                owner: None,
                reason: None,
                repo: None,
                weight: None,
                resource_units: None,
                requires: None,
                tolerations: None,
                conflict_keys: None,
                affinity: None,
                preferred_runner: None,
                size: None,
                cooled: None,
                before: None,
                after: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
                parent: None,
            },
        )
        .await
        .with_context(|| {
            format!(
                "moving {} to {} after ask #{ask_id}",
                task.id,
                if reopen_for_worker { "open" } else { "review" }
            )
        })?;
    if reopen_for_worker {
        tracing::info!("{}: ask #{ask_id} answered with reopen; set open", task.id);
        Ok(DispatchAskOutcome::Reopened)
    } else {
        tracing::info!("{}: ask #{ask_id} answered; returned to review", task.id);
        Ok(DispatchAskOutcome::ResumedReview)
    }
}

impl JudgeRun {
    fn run_brief_kind(&self) -> crate::brief::JudgeKind {
        if self.kind == JudgeKind::Review && self.after_merge {
            crate::brief::JudgeKind::AfterMerge
        } else {
            brief_kind(self.kind)
        }
    }

    fn run_retry_key(&self, task: &TaskId) -> String {
        if self.kind == JudgeKind::Review && self.after_merge {
            after_merge_retry_key(task)
        } else {
            retry_key(self.kind, task)
        }
    }

    fn kind_name(&self) -> &'static str {
        self.run_brief_kind().as_str()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn note(id: i64, agent: &str, kind: NoteKind, text: &str, at: &str) -> Note {
        Note {
            id,
            task: "factory-7".parse().unwrap(),
            agent: agent.parse().unwrap(),
            kind,
            text: text.to_owned(),
            at: at.parse().unwrap(),
        }
    }

    fn detail(notes: Vec<Note>, history: serde_json::Value) -> TaskDetail {
        serde_json::from_value(serde_json::json!({
            "task": {
                "id": "factory-7", "board": "factory", "title": "Fix it", "body": "",
                "acceptance": "", "status": "review", "priority": "p2",
                "owner": "t3:worker", "owner_stale": false, "blockers": [], "ready": false,
                "auto": true, "parent": null, "blocked_reason": null,
                "created_by": "t3:user", "version": 4,
                "created_at": "2026-11-08T10:00:00Z", "updated_at": "2026-11-08T11:00:00Z",
            },
            "notes": notes, "evidence": [], "blocks": [], "children": [],
            "history": history,
        }))
        .unwrap()
    }

    fn parked(at: &str) -> serde_json::Value {
        serde_json::json!({
            "seq": 9, "at": at, "board": "factory", "actor": "t3:worker",
            "type": "task_updated", "task": "factory-7",
            "payload": {"from": "doing", "to": "review"},
        })
    }

    #[test]
    fn a_note_records_a_verdict_only_at_its_start() {
        assert_eq!(
            review_verdict("review: pass. Done."),
            Some(ReviewVerdict::Pass)
        );
        assert_eq!(
            review_verdict("decision: review: PASS"),
            Some(ReviewVerdict::Pass)
        );
        assert_eq!(review_verdict(" review:fail x"), Some(ReviewVerdict::Fail));
        assert_eq!(review_verdict("review: void. y"), Some(ReviewVerdict::Void));
        assert_eq!(review_verdict("goal review: pass"), None);
        assert_eq!(review_verdict("the review: pass"), None);
        assert_eq!(review_verdict("review: later"), None);
    }

    #[test]
    fn a_pass_stands_until_the_task_is_parked_again_or_it_is_withdrawn() {
        let pass = note(
            2,
            "t3:judge",
            NoteKind::Decision,
            "review: pass",
            "2026-11-08T12:00:00Z",
        );
        let me: AgentId = "dispatch:mac".parse().unwrap();
        let started = |by: &str| {
            let text = format!("{JUDGE_NOTE} thread j (agent t3:judge)");
            note(1, by, NoteKind::Note, &text, "2026-11-08T11:30:00Z")
        };
        let judge = started("dispatch:mac");
        let reviewed = |detail: &TaskDetail| match reviewed(detail, &me) {
            Reviewed::Passed(note) | Reviewed::NeedsAfterMerge(note) => Some(Some(note.id)),
            Reviewed::Withdrawn => Some(None),
            Reviewed::Waits => None,
        };
        let before = serde_json::json!([parked("2026-11-08T11:00:00Z")]);
        let passed = detail(vec![judge.clone(), pass.clone()], before.clone());
        assert_eq!(reviewed(&passed), Some(Some(2)));

        // A pass by an agent the dispatcher did not start as this task's judge is none,
        // whoever else names it one.
        assert_eq!(reviewed(&detail(vec![pass.clone()], before.clone())), None);
        let claimed = detail(vec![started("t3:other"), pass.clone()], before.clone());
        assert_eq!(reviewed(&claimed), None);

        // Parked again after the pass: a new review.
        let again = detail(
            vec![judge.clone(), pass.clone()],
            serde_json::json!([parked("2026-11-08T13:00:00Z")]),
        );
        assert_eq!(reviewed(&again), None);

        // No verdict, a plain note, the owner's own pass, or a later fail: no pass.
        assert_eq!(reviewed(&detail(vec![], before.clone())), None);
        let plain = note(
            2,
            "t3:judge",
            NoteKind::Note,
            "review: pass",
            "2026-11-08T12:00:00Z",
        );
        assert_eq!(
            reviewed(&detail(vec![judge.clone(), plain], before.clone())),
            None
        );
        let own = note(
            2,
            "t3:worker",
            NoteKind::Decision,
            "review: pass",
            "2026-11-08T12:00:00Z",
        );
        assert_eq!(
            reviewed(&detail(vec![judge.clone(), own], before.clone())),
            None
        );
        let fail = note(
            3,
            "t3:judge2",
            NoteKind::Decision,
            "review: fail: the tests",
            "2026-11-08T12:30:00Z",
        );
        assert_eq!(
            reviewed(&detail(
                vec![judge.clone(), pass.clone(), fail],
                before.clone()
            )),
            None
        );
        let void = note(
            3,
            "dispatch:mac",
            NoteKind::Decision,
            "review: void. Conflict.",
            "2026-11-08T12:30:00Z",
        );
        assert_eq!(
            reviewed(&detail(vec![judge, pass, void], before)),
            Some(None)
        );
    }

    #[test]
    fn the_pass_note_gives_the_pull_request_the_checks_and_the_summary() {
        let text = "review: pass. The limit is now 80 characters.\nSee https://github.com/o/r/pull/3 for the earlier try.\n- check: cargo test --workspace => 0\ncheck: `cargo fmt --all -- --check` => exit 0\ncheck: no code\npr: https://github.com/o/r/pull/12";
        let pass = note(
            5,
            "t3:judge",
            NoteKind::Decision,
            text,
            "2026-11-08T12:00:00Z",
        );
        let parking = note(
            1,
            "t3:worker",
            NoteKind::Note,
            "note: parked, PR https://github.com/o/r/pull/11",
            "2026-11-08T11:00:00Z",
        );
        let with = detail(vec![parking.clone(), pass.clone()], serde_json::json!([]));
        let repos = ["github.com/o/r".to_owned()];
        let url = |n: u32| PassedPr::Url(format!("https://github.com/o/r/pull/{n}"));
        assert_eq!(passed_pr(&with, &pass, &repos), url(12));
        let checks = passed_checks(text);
        assert_eq!(checks.len(), 2);
        assert_eq!(checks[0].value, "cargo test --workspace");
        assert_eq!(checks[0].exit_code, Some(0));
        assert_eq!(checks[1].value, "cargo fmt --all -- --check");
        assert_eq!(
            passed_summary(text),
            "The limit is now 80 characters.\nSee https://github.com/o/r/pull/3 for the earlier try."
        );

        // Without a `pr:` line: the pass note's link, else the newest note before it.
        let linked = note(
            5,
            "t3:judge",
            NoteKind::Decision,
            "review: pass. Merged in https://github.com/o/r/pull/12.",
            "2026-11-08T12:00:00Z",
        );
        let with = detail(vec![parking.clone(), linked.clone()], serde_json::json!([]));
        assert_eq!(passed_pr(&with, &linked, &repos), url(12));
        let bare = note(
            5,
            "t3:judge",
            NoteKind::Decision,
            "review: pass",
            "2026-11-08T12:00:00Z",
        );
        let with = detail(vec![parking.clone(), bare.clone()], serde_json::json!([]));
        assert_eq!(passed_pr(&with, &bare, &repos), url(11));
        // A link in another agent's note is not the task's pull request.
        let mut others = parking.clone();
        others.agent = "t3:other".parse().unwrap();
        let with_others = detail(vec![others, bare.clone()], serde_json::json!([]));
        assert_eq!(passed_pr(&with_others, &bare, &repos), PassedPr::None);
        // One in a repository the board does not list is not merged.
        let elsewhere = ["github.com/o/other".to_owned()];
        assert!(matches!(
            passed_pr(&with, &bare, &elsewhere),
            PassedPr::Unclear(_)
        ));
        // A `pr:` line that is no URL falls back to the notes, and without one is unclear,
        // not "no pull request".
        let short = note(
            5,
            "t3:judge",
            NoteKind::Decision,
            "review: pass\npr: #12",
            "2026-11-08T12:00:00Z",
        );
        let with_short = detail(vec![parking.clone(), short.clone()], serde_json::json!([]));
        assert_eq!(passed_pr(&with_short, &short, &repos), url(11));
        let alone = detail(vec![short.clone()], serde_json::json!([]));
        assert!(matches!(
            passed_pr(&alone, &short, &repos),
            PassedPr::Unclear(_)
        ));
        assert_eq!(passed_summary(&bare.text), "The review passed.");
        // `pr: none` says the task has no pull request, whatever other notes link.
        let none = note(
            5,
            "t3:judge",
            NoteKind::Decision,
            "review: pass. A report.\npr: none",
            "2026-11-08T12:00:00Z",
        );
        let with = detail(vec![parking, none.clone()], serde_json::json!([]));
        assert_eq!(passed_pr(&with, &none, &repos), PassedPr::None);
    }

    #[test]
    fn a_long_summary_is_cut_to_the_servers_limit() {
        let text = format!("review: pass. {}", "a".repeat(SUMMARY_CHARS_MAX + 50));
        let summary = passed_summary(&text);
        assert_eq!(summary.chars().count(), SUMMARY_CHARS_MAX);
        assert!(summary.ends_with('…'));
    }

    #[test]
    fn noted_pr_picks_the_newest_url_in_the_boards_repositories() {
        let repos = ["github.com/o/r".to_owned()];
        let own = note(
            1,
            "t3:worker",
            NoteKind::Finding,
            "PR https://github.com/o/r/pull/38 opened",
            "2026-11-13T08:37:00Z",
        );
        let short = note(
            2,
            "t3:worker",
            NoteKind::Decision,
            "PR o/r#38 squash-merged as 22b65998f3",
            "2026-11-13T09:05:00Z",
        );
        let other = note(
            3,
            "t3:worker",
            NoteKind::Note,
            "related https://github.com/o/other/pull/99",
            "2026-11-13T09:10:00Z",
        );
        let d = detail(vec![own, short, other], serde_json::json!([]));
        assert_eq!(
            noted_pr_candidates(&d, &repos)
                .first()
                .map(|c| c.url.as_str()),
            Some("https://github.com/o/r/pull/38")
        );
        assert_eq!(
            noted_pr_candidates(&d, &[]).first().map(|c| c.url.as_str()),
            Some("https://github.com/o/other/pull/99")
        );

        // A note naming both the board's PR and a later PR in another repo still picks the
        // board's PR.
        let mixed = note(
            4,
            "t3:worker",
            NoteKind::Note,
            "PR https://github.com/o/r/pull/41 opened; related https://github.com/o/other/pull/99",
            "2026-11-13T09:15:00Z",
        );
        let d = detail(vec![mixed], serde_json::json!([]));
        assert_eq!(
            noted_pr_candidates(&d, &repos)
                .first()
                .map(|c| c.url.as_str()),
            Some("https://github.com/o/r/pull/41")
        );
    }

    #[test]
    fn noted_worker_branch_picks_the_newest_dispatcher_start_note() {
        let first = note(
            1,
            "dispatch:mac",
            NoteKind::Note,
            "note: the dispatcher started a worker for this task on branch task/factory-7: https://t3.example.test/threads/1",
            "2026-11-13T08:00:00Z",
        );
        let second = note(
            2,
            "dispatch:mac",
            NoteKind::Note,
            "note: the dispatcher started a worker for this task on branch task/factory-7-20261113-083000: https://t3.example.test/threads/2",
            "2026-11-13T08:30:00Z",
        );
        let spoofed = note(
            3,
            "t3:worker",
            NoteKind::Note,
            "note: the dispatcher started a worker for this task on branch task/fake: https://t3.example.test/threads/3",
            "2026-11-13T08:35:00Z",
        );
        let d = detail(
            vec![first.clone(), second.clone(), spoofed],
            serde_json::json!([]),
        );
        assert_eq!(
            noted_worker_branch(&d),
            Some(Some("task/factory-7-20261113-083000".to_owned()))
        );
        assert_eq!(
            noted_worker_branches(&d),
            Some(vec![
                "task/factory-7-20261113-083000".to_owned(),
                "task/factory-7".to_owned(),
            ])
        );

        // Forced-shutdown Trail Rule notes naming a branch are also recovered newest-first.
        let trail = note(
            4,
            "dispatch:mac",
            NoteKind::Note,
            "trail: forced shutdown interrupted in-flight managed worker run run-1 on branch `task/factory-7-20261113-090000` -> preempted on mac",
            "2026-11-13T09:00:00Z",
        );
        let d_trail = detail(
            vec![first.clone(), second.clone(), trail],
            serde_json::json!([]),
        );
        assert_eq!(
            noted_worker_branches(&d_trail),
            Some(vec![
                "task/factory-7-20261113-090000".to_owned(),
                "task/factory-7-20261113-083000".to_owned(),
                "task/factory-7".to_owned(),
            ])
        );

        // Non-worker forced-shutdown notes (e.g. review runs on review/* branches) are ignored
        // so they neither pollute worker resume candidates nor suppress origin/task/<id> fallback.
        let review_trail = note(
            5,
            "dispatch:mac",
            NoteKind::Note,
            "trail: forced shutdown interrupted in-flight managed review run run-2 on branch `review/factory-7` -> preempted on mac",
            "2026-11-13T09:05:00Z",
        );
        let d_review_trail = detail(
            vec![first.clone(), second.clone(), review_trail.clone()],
            serde_json::json!([]),
        );
        assert_eq!(
            noted_worker_branches(&d_review_trail),
            Some(vec![
                "task/factory-7-20261113-083000".to_owned(),
                "task/factory-7".to_owned(),
            ])
        );
        assert_eq!(
            noted_worker_branches(&detail(vec![review_trail], serde_json::json!([]))),
            None
        );

        // Non-worker forced-shutdown notes without a branch (verdict/merge/in-place review)
        // must return None rather than Some(vec![]) so canonical origin/task/<id> fallback runs.
        let verdict_trail = note(
            6,
            "dispatch:mac",
            NoteKind::Note,
            "trail: forced shutdown interrupted in-flight managed verdict run run-3 -> preempted on mac",
            "2026-11-13T09:10:00Z",
        );
        let merge_trail = note(
            7,
            "dispatch:mac",
            NoteKind::Note,
            "trail: forced shutdown interrupted in-flight managed merge run run-4 -> preempted on mac",
            "2026-11-13T09:11:00Z",
        );
        let in_place_review_trail = note(
            8,
            "dispatch:mac",
            NoteKind::Note,
            "trail: forced shutdown interrupted in-flight managed review run run-5 -> preempted on mac",
            "2026-11-13T09:12:00Z",
        );
        assert_eq!(
            noted_worker_branches(&detail(
                vec![verdict_trail, merge_trail, in_place_review_trail],
                serde_json::json!([]),
            )),
            None
        );

        // An in-place dispatcher start stops scanning so an older branch is not reused,
        // even when followed by a branchless forced-shutdown worker trail note (and ignoring
        // any `on branch ...` text in the trailing reason after ` -> `).
        let in_place = note(
            9,
            "dispatch:mac",
            NoteKind::Note,
            "note: the dispatcher started a worker for this task: https://t3.example.test/threads/4",
            "2026-11-13T09:15:00Z",
        );
        let branchless_worker_trail = note(
            10,
            "dispatch:mac",
            NoteKind::Note,
            "trail: forced shutdown interrupted in-flight managed worker run run-6 -> preempted on mac: saw on branch `task/bogus`",
            "2026-11-13T09:20:00Z",
        );
        let d_in_place = detail(
            vec![first.clone(), second.clone(), in_place.clone()],
            serde_json::json!([]),
        );
        assert_eq!(noted_worker_branch(&d_in_place), Some(None));
        assert_eq!(noted_worker_branches(&d_in_place), Some(vec![]));

        let d_in_place_interrupted = detail(
            vec![first, second, in_place, branchless_worker_trail.clone()],
            serde_json::json!([]),
        );
        assert_eq!(noted_worker_branches(&d_in_place_interrupted), Some(vec![]));
        assert_eq!(
            noted_worker_branches(&detail(
                vec![branchless_worker_trail],
                serde_json::json!([])
            )),
            None
        );

        // Without any dispatcher start note: None.
        let d = detail(vec![], serde_json::json!([]));
        assert_eq!(noted_worker_branch(&d), None);
        assert_eq!(noted_worker_branches(&d), None);
    }

    #[test]
    fn noted_pr_none_matches_current_round_and_stops_at_reopen_or_new_worker() {
        let repos = ["github.com/o/r".to_owned()];
        let start1 = note(
            1,
            "dispatch:mac",
            NoteKind::Note,
            "note: the dispatcher started a worker for this task on branch task/factory-7: https://t3.example.test/threads/1",
            "2026-11-13T08:00:00Z",
        );
        let none_line = note(
            2,
            "t3:worker",
            NoteKind::Note,
            "Done.\npr: none",
            "2026-11-13T08:10:00Z",
        );
        assert!(noted_pr_none(
            &detail(
                vec![start1.clone(), none_line.clone()],
                serde_json::json!([])
            ),
            &repos
        ));

        let bullet_none = note(
            2,
            "t3:worker",
            NoteKind::Note,
            "Superseded by https://github.com/o/r/pull/40\n- pr: none.",
            "2026-11-13T08:10:00Z",
        );
        assert!(noted_pr_none(
            &detail(vec![bullet_none], serde_json::json!([])),
            &repos
        ));

        // Prose mentioning `pr: none` inline does not trigger.
        for prose in [
            "Fixed pr: none parsing; PR pending.",
            "Report written (not pr: none).",
            "expr: none and pr: none_yet",
        ] {
            let n = note(
                2,
                "t3:worker",
                NoteKind::Note,
                prose,
                "2026-11-13T08:10:00Z",
            );
            assert!(
                !noted_pr_none(&detail(vec![n], serde_json::json!([])), &repos),
                "{prose}"
            );
        }

        // A newer note in the same round naming a same-repo PR overrides an earlier pr: none.
        let later_pr = note(
            3,
            "t3:worker",
            NoteKind::Note,
            "Opened PR https://github.com/o/r/pull/42 after all",
            "2026-11-13T08:15:00Z",
        );
        assert!(!noted_pr_none(
            &detail(
                vec![start1.clone(), none_line.clone(), later_pr],
                serde_json::json!([])
            ),
            &repos
        ));

        // A later review decision (fail, void, or pass) or a newer worker start clears an
        // older round's pr: none.
        let fail = note(
            3,
            "t3:judge",
            NoteKind::Decision,
            "review: fail: needs a code fix",
            "2026-11-13T08:20:00Z",
        );
        let pass = note(
            3,
            "t3:judge",
            NoteKind::Decision,
            "review: pass. Earlier round.\npr: none",
            "2026-11-13T08:20:00Z",
        );
        let start2 = note(
            4,
            "dispatch:mac",
            NoteKind::Note,
            "note: the dispatcher started a worker for this task on branch task/factory-7-20261113-082500: https://t3.example.test/threads/2",
            "2026-11-13T08:25:00Z",
        );
        assert!(!noted_pr_none(
            &detail(
                vec![start1.clone(), none_line.clone(), fail],
                serde_json::json!([])
            ),
            &repos
        ));
        assert!(!noted_pr_none(
            &detail(vec![start1.clone(), pass], serde_json::json!([])),
            &repos
        ));
        assert!(!noted_pr_none(
            &detail(vec![start1, none_line, start2], serde_json::json!([])),
            &repos
        ));
    }

    #[test]
    fn parked_in_review_at_and_within_pr_wait_respect_bounds() {
        let d = detail(vec![], serde_json::json!([parked("2026-11-08T11:30:00Z")]));
        let t: Timestamp = "2026-11-08T11:30:00Z".parse().unwrap();
        assert_eq!(parked_in_review_at(&d), t);
        assert!(within_pr_wait(t, t));
        assert!(within_pr_wait(
            t,
            t + REVIEW_PR_WAIT - TimeDelta::seconds(1)
        ));
        assert!(!within_pr_wait(t, t + REVIEW_PR_WAIT));
        assert!(within_pr_wait(t, t - TimeDelta::minutes(1)));
        assert!(!within_pr_wait(t, t - TimeDelta::minutes(10)));

        // Falls back to task.updated_at when history lacks a review transition.
        let empty = detail(vec![], serde_json::json!([]));
        assert_eq!(parked_in_review_at(&empty), empty.task.updated_at);
    }

    #[test]
    fn after_merge_checks_parses_tags_and_strips_from_summary() {
        let text = "review: pass. Added the lock.\n\
                    check: cargo test --workspace => 0\n\
                    - after merge: deploy/upgrade.sh --yes and verify /healthz\n\
                    * After-Merge: reinstall board on home devices\n\
                    after merge: none.\n\
                    after merge: n/a\n\
                    after merge:   \n\
                    pr: https://github.com/o/r/pull/42";
        assert_eq!(
            after_merge_checks(text),
            vec![
                "deploy/upgrade.sh --yes and verify /healthz".to_owned(),
                "reinstall board on home devices".to_owned(),
            ]
        );
        assert_eq!(passed_summary(text), "Added the lock.");
    }

    #[test]
    fn after_merge_handoff_roundtrips_and_combines_pre_and_post_merge_checks() {
        let me: AgentId = "dispatch:mac".parse().unwrap();
        let before = serde_json::json!([parked("2026-11-08T11:00:00Z")]);
        let start1 = note(
            1,
            "dispatch:mac",
            NoteKind::Note,
            &format!("{JUDGE_NOTE} thread j1 (agent t3:judge1)"),
            "2026-11-08T11:05:00Z",
        );
        let pre_pass = note(
            2,
            "t3:judge1",
            NoteKind::Decision,
            "review: pass. Code verified.\ncheck: cargo test --workspace => 0\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/o/r/pull/42",
            "2026-11-08T11:10:00Z",
        );
        // Before the dispatcher writes AFTER_MERGE_READY_NOTE: Reviewed::Passed (to merge first).
        let d_pre = detail(vec![start1.clone(), pre_pass.clone()], before.clone());
        assert!(matches!(reviewed(&d_pre, &me), Reviewed::Passed(n) if n.id == 2));

        let pr = PullRequest {
            url: "https://github.com/o/r/pull/42".to_owned(),
            state: PrState::Merged,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/factory-7".to_owned(),
            head_oid: "111111111111".to_owned(),
            cross_repository: false,
            merge_commit: Some("deadbeef1234".to_owned()),
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            checks: Checks::Passed,
            passed_checks: Vec::new(),
            billing_refused_checks: Vec::new(),
            review_decision: ReviewDecision::None,
        };
        let ready = note(
            3,
            "dispatch:mac",
            NoteKind::Note,
            &format_after_merge_ready_note(
                pre_pass.id,
                Some(&pr),
                &after_merge_checks(&pre_pass.text),
            ),
            "2026-11-08T11:15:00Z",
        );
        // After AFTER_MERGE_READY_NOTE: Reviewed::NeedsAfterMerge.
        let d_wait = detail(
            vec![start1.clone(), pre_pass.clone(), ready.clone()],
            before.clone(),
        );
        assert!(matches!(reviewed(&d_wait, &me), Reviewed::NeedsAfterMerge(n) if n.id == 2));
        let info = after_merge_ready_info(&d_wait, pre_pass.id).unwrap();
        assert_eq!(
            info.pr_url.as_deref(),
            Some("https://github.com/o/r/pull/42")
        );
        assert_eq!(info.merge_commit.as_deref(), Some("deadbeef1234"));
        assert_eq!(info.base_ref.as_deref(), Some("main"));

        // After-merge judge starts and writes a clean pass without `after merge:` lines.
        let start2 = note(
            4,
            "dispatch:mac",
            NoteKind::Note,
            &format!("{JUDGE_NOTE} thread j2 (after-merge) (agent t3:judge2)"),
            "2026-11-08T11:16:00Z",
        );
        let post_pass = note(
            5,
            "t3:judge2",
            NoteKind::Decision,
            "review: pass. Deployed and verified.\ncheck: deploy/upgrade.sh --yes deadbeef1234 => 0\npr: https://github.com/o/r/pull/42",
            "2026-11-08T11:20:00Z",
        );
        let d_post = detail(
            vec![start1, pre_pass, ready, start2, post_pass.clone()],
            before,
        );
        assert!(matches!(reviewed(&d_post, &me), Reviewed::Passed(n) if n.id == 5));
        let checks = collect_pass_checks(&d_post, &post_pass);
        assert_eq!(checks.len(), 2, "{checks:?}");
        assert_eq!(checks[0].value, "cargo test --workspace");
        assert_eq!(checks[1].value, "deploy/upgrade.sh --yes deadbeef1234");
    }

    #[test]
    fn passed_pr_prefers_after_merge_handoff_over_stale_owner_notes_and_loop_guard_catches_bypasses()
     {
        let repos = ["github.com/o/r".to_owned()];
        let stale_owner_note = note(
            1,
            "t3:worker",
            NoteKind::Note,
            "Earlier attempt: https://github.com/o/r/pull/10",
            "2026-11-08T11:01:00Z",
        );
        // Case A: handoff recorded PR #20; after-merge pass omits `pr:` -> resolves PR #20,
        // NOT stale owner PR #10.
        let ready_pr20 = note(
            2,
            "dispatch:mac",
            NoteKind::Note,
            "note: merged; waiting for after-merge checks (pass #1):\npr: https://github.com/o/r/pull/20\nbase: main",
            "2026-11-08T11:10:00Z",
        );
        let post_omitted_pr = note(
            3,
            "t3:judge2",
            NoteKind::Decision,
            "review: pass. Deployed.",
            "2026-11-08T11:15:00Z",
        );
        let d_pr20 = detail(
            vec![
                stale_owner_note.clone(),
                ready_pr20.clone(),
                post_omitted_pr.clone(),
            ],
            serde_json::json!([]),
        );
        assert_eq!(
            passed_pr(&d_pr20, &post_omitted_pr, &repos),
            PassedPr::Url("https://github.com/o/r/pull/20".to_owned())
        );

        // Case B: handoff recorded `pr: none`; after-merge pass omits `pr:` -> resolves None,
        // NOT stale owner PR #10.
        let ready_none = note(
            2,
            "dispatch:mac",
            NoteKind::Note,
            "note: merged; waiting for after-merge checks (pass #1):\npr: none",
            "2026-11-08T11:10:00Z",
        );
        let d_none = detail(
            vec![stale_owner_note, ready_none, post_omitted_pr.clone()],
            serde_json::json!([]),
        );
        assert_eq!(passed_pr(&d_none, &post_omitted_pr, &repos), PassedPr::None);

        // Case C: loop guard catches same PR, `pr: none` after PR #20, and repeated PRs,
        // while allowing one brand-new follow-up PR #21.
        assert!(after_merge_loop_detected(
            &d_pr20,
            post_omitted_pr.id,
            Some("https://github.com/o/r/pull/20")
        ));
        assert!(after_merge_loop_detected(&d_pr20, post_omitted_pr.id, None));
        assert!(!after_merge_loop_detected(
            &d_pr20,
            post_omitted_pr.id,
            Some("https://github.com/o/r/pull/21")
        ));
        // Two prior handoffs in the same round cap any further follow-up handoff.
        let ready_pr21 = note(
            4,
            "dispatch:mac",
            NoteKind::Note,
            "note: merged; waiting for after-merge checks (pass #3):\npr: https://github.com/o/r/pull/21\nbase: main",
            "2026-11-08T11:20:00Z",
        );
        let d_two = detail(vec![ready_pr20, ready_pr21], serde_json::json!([]));
        assert!(after_merge_loop_detected(
            &d_two,
            5,
            Some("https://github.com/o/r/pull/22")
        ));
    }

    #[test]
    fn merge_hold_tracks_per_head_resets_on_change_and_deserializes_legacy_json() {
        let t0: Timestamp = "2026-11-24T12:00:00Z".parse().unwrap();
        // Legacy state without `hold` deserializes cleanly.
        let mut merge: Merge = serde_json::from_value(serde_json::json!({
            "read_at": t0,
            "failed_head": "aaa111",
        }))
        .unwrap();
        assert_eq!(merge.hold, None);

        assert!(!merge.track_hold(MergeHoldKind::FailedChecks, "aaa111", t0));
        assert!(!merge.track_hold(
            MergeHoldKind::FailedChecks,
            "aaa111",
            t0 + PR_HOLD_WAIT - TimeDelta::seconds(1),
        ));
        assert!(merge.track_hold(MergeHoldKind::FailedChecks, "aaa111", t0 + PR_HOLD_WAIT));

        // Pushing a new head resets the hold timer.
        assert!(!merge.track_hold(MergeHoldKind::FailedChecks, "bbb222", t0 + PR_HOLD_WAIT));
        assert!(!merge.track_hold(
            MergeHoldKind::FailedChecks,
            "bbb222",
            t0 + PR_HOLD_WAIT + TimeDelta::minutes(29),
        ));
        assert!(merge.track_hold(
            MergeHoldKind::FailedChecks,
            "bbb222",
            t0 + PR_HOLD_WAIT + PR_HOLD_WAIT,
        ));

        // Clearing the hold (e.g. a check rerun goes Pending) starts fresh next time.
        merge.clear_hold();
        assert_eq!(merge.hold, None);
        assert!(!merge.track_hold(
            MergeHoldKind::FailedChecks,
            "bbb222",
            t0 + TimeDelta::hours(2),
        ));

        // Backward clock jump resets `since` rather than stalling forever.
        assert!(!merge.track_hold(
            MergeHoldKind::FailedChecks,
            "bbb222",
            t0 + TimeDelta::hours(1),
        ));
        assert_eq!(merge.hold.as_ref().unwrap().since, t0 + TimeDelta::hours(1));

        // Entering a newer review round resets stale failed_head and hold.
        merge.read_at = t0 + TimeDelta::hours(1);
        merge.reset_if_before(t0 + TimeDelta::hours(2));
        assert_eq!(merge.failed_head, None);
        assert_eq!(merge.hold, None);

        assert!(answer_requests_reopen("Reopen for a worker"));
        assert!(answer_requests_reopen("  reopen "));
        assert!(!answer_requests_reopen("Approved — resume merge"));
    }

    #[test]
    fn dispatch_blocked_to_review_keeps_standing_pass_while_doing_or_other_invalidates() {
        let me: AgentId = "dispatch:mac".parse().unwrap();
        let started = note(
            1,
            "dispatch:mac",
            NoteKind::Note,
            &format!("{JUDGE_NOTE} thread j (agent t3:judge)"),
            "2026-11-08T11:30:00Z",
        );
        let pass = note(
            2,
            "t3:judge",
            NoteKind::Decision,
            "review: pass",
            "2026-11-08T12:00:00Z",
        );
        let dispatch_resume = serde_json::json!([
            parked("2026-11-08T11:00:00Z"),
            {
                "seq": 10, "at": "2026-11-08T12:30:00Z", "board": "factory",
                "actor": "dispatch:mac", "type": "task_updated", "task": "factory-7",
                "payload": {"from": "review", "to": "blocked"},
            },
            {
                "seq": 11, "at": "2026-11-08T12:40:00Z", "board": "factory",
                "actor": "dispatch:mac", "type": "task_updated", "task": "factory-7",
                "payload": {"from": "blocked", "to": "review"},
            },
        ]);
        let d = detail(vec![started.clone(), pass.clone()], dispatch_resume);
        assert!(matches!(reviewed(&d, &me), Reviewed::Passed(n) if n.id == 2));

        // Non-dispatch blocked -> review invalidates the standing pass.
        let worker_resume = serde_json::json!([
            parked("2026-11-08T11:00:00Z"),
            {
                "seq": 11, "at": "2026-11-08T12:40:00Z", "board": "factory",
                "actor": "t3:worker", "type": "task_updated", "task": "factory-7",
                "payload": {"from": "blocked", "to": "review"},
            },
        ]);
        let d = detail(vec![started.clone(), pass.clone()], worker_resume);
        assert_eq!(reviewed(&d, &me), Reviewed::Waits);

        // Moving to doing after pass invalidates it even if dispatch later moved blocked -> review.
        let via_doing = serde_json::json!([
            parked("2026-11-08T11:00:00Z"),
            {
                "seq": 10, "at": "2026-11-08T12:20:00Z", "board": "factory",
                "actor": "t3:worker", "type": "task_updated", "task": "factory-7",
                "payload": {"from": "review", "to": "doing"},
            },
            {
                "seq": 11, "at": "2026-11-08T12:40:00Z", "board": "factory",
                "actor": "dispatch:mac", "type": "task_updated", "task": "factory-7",
                "payload": {"from": "blocked", "to": "review"},
            },
        ]);
        let d = detail(vec![started, pass], via_doing);
        assert_eq!(reviewed(&d, &me), Reviewed::Waits);
    }

    #[test]
    fn passed_head_and_same_head_sha_and_summary_strip_head_tag() {
        let pass = note(
            2,
            "t3:judge",
            NoteKind::Decision,
            "decision: review: pass. Verified shared PR gate.\n\
             check: cargo test => 0\n\
             head: 0931f5f12345\n\
             pr: https://github.com/o/r/pull/58",
            "2026-11-21T01:57:25Z",
        );
        assert_eq!(passed_head(&pass).as_deref(), Some("0931f5f12345"));
        assert_eq!(passed_summary(&pass.text), "Verified shared PR gate.");

        let full = "0931f5f1234567890abcdef1234567890abcdef1";
        assert!(same_head_sha("0931f5f", full));
        assert!(same_head_sha(full, "0931F5F12345"));
        assert!(!same_head_sha("0931f5", full)); // shorter than 7 hex chars
        assert!(!same_head_sha("deadbeef", full));
        assert!(same_head_sha("head-1", "head-1"));
        assert!(!same_head_sha("head-1", "head-2"));

        let pass_ref = note(
            3,
            "t3:judge",
            NoteKind::Decision,
            "review: pass. OK.\n- headRefOid: `deadbeef1234`.\npr: https://github.com/o/r/pull/58",
            "2026-11-21T01:58:00Z",
        );
        assert_eq!(passed_head(&pass_ref).as_deref(), Some("deadbeef1234"));
        assert_eq!(passed_summary(&pass_ref.text), "OK.");
    }

    #[test]
    fn task_shares_pr_matches_notes_evidence_head_sha_and_skips_unrelated_tasks() {
        let repos = vec!["github.com/o/r".to_owned()];
        let pr58 = "https://github.com/o/r/pull/58";
        let pr60 = "https://github.com/o/r/pull/60";
        let head = "0931f5f1234567890abcdef1234567890abcdef1";

        // 1. Task in review whose worker note names PR #58 -> shares PR.
        let mut d = detail(
            vec![note(
                1,
                "t3:worker",
                NoteKind::Note,
                "Opened https://github.com/o/r/pull/58/files (head 0931f5f).",
                "2026-11-21T01:56:22Z",
            )],
            serde_json::json!([]),
        );
        assert!(task_shares_pr(&d, pr58, head, &repos, None, None));
        assert!(!task_shares_pr(&d, pr60, head, &repos, None, None));

        // 2. Reopened open task after review: fail (owner cleared to None) -> STILL shares PR #58.
        d.task.status = TaskStatus::Open;
        d.task.owner = None;
        d.notes.push(note(
            2,
            "t3:judge",
            NoteKind::Decision,
            "review: fail. Two findings.",
            "2026-11-21T01:57:37Z",
        ));
        assert!(task_shares_pr(&d, pr58, head, &repos, None, None));

        // 3. Once a new worker opens PR #60 on that task -> no longer shares PR #58.
        d.notes.push(note(
            3,
            "t3:worker2",
            NoteKind::Note,
            "Opened https://github.com/o/r/pull/60 instead.",
            "2026-11-21T02:02:00Z",
        ));
        assert!(!task_shares_pr(&d, pr58, head, &repos, None, None));
        assert!(task_shares_pr(&d, pr60, head, &repos, None, None));

        // 4. Untouched open backlog task casually mentioning PR #58 -> does NOT share PR #58.
        let mut backlog = detail(
            vec![note(
                1,
                "t3:planner",
                NoteKind::Note,
                "Related to https://github.com/o/r/pull/58.",
                "2026-11-21T01:50:00Z",
            )],
            serde_json::json!([]),
        );
        backlog.task.status = TaskStatus::Open;
        backlog.task.owner = None;
        assert!(!task_shares_pr(&backlog, pr58, head, &repos, None, None));

        // 5. Task in review citing ONLY head SHA (no PR URL) -> shares PR by head SHA.
        let sha_only = detail(
            vec![note(
                1,
                "t3:worker",
                NoteKind::Note,
                "Included in commit 0931f5f12345.",
                "2026-11-21T01:56:22Z",
            )],
            serde_json::json!([]),
        );
        assert!(task_shares_pr(&sha_only, pr58, head, &repos, None, None));
        assert!(!task_shares_pr(
            &sha_only,
            pr58,
            "deadbeef00000000000000000000000000000000",
            &repos,
            None,
            None,
        ));

        // 6. Task with PR evidence (no PR URL in notes) -> shares PR by evidence.
        let mut with_ev = detail(vec![], serde_json::json!([]));
        with_ev.evidence.push(board_proto::Evidence {
            kind: EvidenceKind::Pr,
            value: pr58.to_owned(),
            exit_code: None,
            agent: "t3:worker".parse().unwrap(),
            at: "2026-11-21T01:56:22Z".parse().unwrap(),
        });
        assert!(task_shares_pr(&with_ev, pr58, head, &repos, None, None));

        // 7. Done or dropped task never holds a PR merge.
        let mut done = sha_only;
        done.task.status = TaskStatus::Done;
        assert!(!task_shares_pr(&done, pr58, head, &repos, None, None));
        done.task.status = TaskStatus::Dropped;
        assert!(!task_shares_pr(&done, pr58, head, &repos, None, None));
    }

    #[test]
    fn task_shares_pr_ignores_blocked_downstream_and_no_commit_yield_notes() {
        let repos = vec!["github.com/o/r".to_owned()];
        let pr321 = "https://github.com/o/r/pull/321";
        let pr40 = "https://github.com/o/r/pull/40";
        let head = "0e2ceedadc31888e2e839a699987eddaf6385dd6";
        let merging_id: TaskId = "factory-504".parse().unwrap();

        let claimed_history = serde_json::json!([
            {
                "seq": 1, "at": "2026-12-25T19:10:00Z", "board": "factory", "actor": "antigravity:w1",
                "type": "task_claimed", "task": "factory-7", "payload": {},
            },
            {
                "seq": 2, "at": "2026-12-25T19:14:00Z", "board": "factory", "actor": "antigravity:w1",
                "type": "task_updated", "task": "factory-7",
                "payload": {"from": "doing", "to": "open"},
            },
        ]);

        // 1. Open task blocked on the merging task citing PR URL, PR number, and head SHA in
        //    a yield note (even with an explicit `pr:` line) must NOT share the PR.
        let mut blocked_open = detail(
            vec![
                note(
                    1,
                    "dispatch:pro",
                    NoteKind::Note,
                    &format!("{WORKER_NOTE_PREFIX} on branch task/factory-7: acp run 1"),
                    "2026-12-25T19:09:00Z",
                ),
                note(
                    2,
                    "antigravity:w1",
                    NoteKind::Note,
                    "Yielding to factory-504 (PR #321, https://github.com/o/r/pull/321, head 0e2ceeda).\npr: https://github.com/o/r/pull/321",
                    "2026-12-25T19:14:00Z",
                ),
            ],
            claimed_history.clone(),
        );
        blocked_open.task.status = TaskStatus::Open;
        blocked_open.task.owner = None;
        blocked_open.task.blockers = vec![merging_id.clone()];
        assert!(!task_shares_pr(
            &blocked_open,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));

        // Same for a Blocked task explicitly blocked on the merging task.
        blocked_open.task.status = TaskStatus::Blocked;
        assert!(!task_shares_pr(
            &blocked_open,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));

        // 2. Open task NOT blocked on the merging task that yielded without commits (never
        //    reached review, no PR evidence, no `pr:` line) citing PR URL / #321 / head SHA
        //    must NOT share the PR — even BEFORE empty-worktree cleanup runs.
        let mut unblocked_yield = detail(
            vec![
                note(
                    1,
                    "dispatch:pro",
                    NoteKind::Note,
                    &format!("{WORKER_NOTE_PREFIX} on branch task/factory-7: acp run 1"),
                    "2026-12-25T19:09:00Z",
                ),
                note(
                    2,
                    "antigravity:w1",
                    NoteKind::Note,
                    "Yielding to factory-504 (PR #321, https://github.com/o/r/pull/321, currently in review, head 0e2ceeda) due to lease overlap.",
                    "2026-12-25T19:14:00Z",
                ),
            ],
            claimed_history.clone(),
        );
        unblocked_yield.task.status = TaskStatus::Open;
        unblocked_yield.task.owner = None;
        assert!(!task_shares_pr(
            &unblocked_yield,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));

        // Head-SHA-only yield note without PR URL also must NOT share the PR.
        let mut sha_yield = unblocked_yield.clone();
        sha_yield.notes[1].text =
            "Yielding to factory-504 (PR #321, currently in review, head 0e2ceeda).".to_owned();
        assert!(!task_shares_pr(
            &sha_yield,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));

        // 3. Even an explicit `pr: <url>` line in a round terminated by `(worker stopped
        //    without commits)` must NOT hold the PR once returned to open.
        let mut explicit_no_commit = detail(
            vec![
                note(
                    1,
                    "dispatch:pro",
                    NoteKind::Note,
                    &format!("{WORKER_NOTE_PREFIX} on branch task/factory-7: acp run 1"),
                    "2026-12-25T19:09:00Z",
                ),
                note(
                    2,
                    "antigravity:w1",
                    NoteKind::Note,
                    "Yielding to factory-504.\npr: https://github.com/o/r/pull/321",
                    "2026-12-25T19:14:00Z",
                ),
                note(
                    3,
                    "dispatch:pro",
                    NoteKind::Note,
                    "removed empty worker worktree and deleted local branch task/factory-7 (worker stopped without commits)",
                    "2026-12-25T19:15:00Z",
                ),
            ],
            claimed_history.clone(),
        );
        explicit_no_commit.task.status = TaskStatus::Open;
        explicit_no_commit.task.owner = None;
        assert!(!task_shares_pr(
            &explicit_no_commit,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));

        // 4. Open task with prior `review: fail` on PR #40 followed by a later no-commit
        //    yield round citing PR #321 -> does NOT hold PR #321, STILL holds PR #40.
        let mut reviewed_then_yielded = detail(
            vec![
                note(
                    1,
                    "dispatch:pro",
                    NoteKind::Note,
                    &format!("{WORKER_NOTE_PREFIX} on branch task/factory-7: acp run 1"),
                    "2026-12-25T18:00:00Z",
                ),
                note(
                    2,
                    "antigravity:w0",
                    NoteKind::Note,
                    "Opened https://github.com/o/r/pull/40.",
                    "2026-12-25T18:10:00Z",
                ),
                note(
                    3,
                    "antigravity:judge",
                    NoteKind::Decision,
                    "review: fail. Needs tests.",
                    "2026-12-25T18:20:00Z",
                ),
                note(
                    4,
                    "dispatch:pro",
                    NoteKind::Note,
                    &format!("{WORKER_NOTE_PREFIX} on branch task/factory-7: acp run 2"),
                    "2026-12-25T19:09:00Z",
                ),
                note(
                    5,
                    "antigravity:w1",
                    NoteKind::Note,
                    "Yielding to factory-504 (https://github.com/o/r/pull/321, head 0e2ceeda).",
                    "2026-12-25T19:14:00Z",
                ),
                note(
                    6,
                    "dispatch:pro",
                    NoteKind::Note,
                    "removed empty worker worktree and deleted local branch task/factory-7 (worker stopped without commits)",
                    "2026-12-25T19:15:00Z",
                ),
            ],
            claimed_history.clone(),
        );
        reviewed_then_yielded.task.status = TaskStatus::Open;
        reviewed_then_yielded.task.owner = None;
        assert!(!task_shares_pr(
            &reviewed_then_yielded,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));
        assert!(task_shares_pr(
            &reviewed_then_yielded,
            pr40,
            "1111111111111111111111111111111111111111",
            &repos,
            None,
            Some(&merging_id),
        ));

        // 5. Positive: open task NOT blocked on merging task with explicit `PR: <url>` tag
        //    from a commit-bearing round (no empty-worktree cleanup) STILL holds the PR.
        let mut explicit_open = detail(
            vec![note(
                1,
                "antigravity:w1",
                NoteKind::Note,
                "Pushed partial work; handing off.\nPR: https://github.com/o/r/pull/321",
                "2026-12-25T19:14:00Z",
            )],
            claimed_history.clone(),
        );
        explicit_open.task.status = TaskStatus::Open;
        explicit_open.task.owner = None;
        assert!(task_shares_pr(
            &explicit_open,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));

        // 6. Positive: open task NOT blocked on merging task with PR evidence STILL holds.
        let mut ev_open = detail(vec![], claimed_history);
        ev_open.task.status = TaskStatus::Open;
        ev_open.task.owner = None;
        ev_open.evidence.push(board_proto::Evidence {
            kind: EvidenceKind::Pr,
            value: pr321.to_owned(),
            exit_code: None,
            agent: "antigravity:w1".parse().unwrap(),
            at: "2026-12-25T19:14:00Z".parse().unwrap(),
        });
        assert!(task_shares_pr(
            &ev_open,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));

        // 7. Positive: a Review task blocked on merging_id (ALONGSIDE_RULE: claimed and
        //    parked in review in its blocker's PR) STILL holds the PR until it passes.
        let mut alongside_review = detail(
            vec![note(
                1,
                "antigravity:w1",
                NoteKind::Note,
                "Included in https://github.com/o/r/pull/321.",
                "2026-12-25T19:14:00Z",
            )],
            serde_json::json!([parked("2026-12-25T19:14:00Z")]),
        );
        alongside_review.task.status = TaskStatus::Review;
        alongside_review.task.blockers = vec![merging_id.clone()];
        assert!(task_shares_pr(
            &alongside_review,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));

        // 8. Positive: a Blocked sibling task NOT blocked on merging_id that legitimately
        //    shares the PR STILL holds the PR.
        let mut blocked_sibling = alongside_review;
        blocked_sibling.task.status = TaskStatus::Blocked;
        blocked_sibling.task.blockers = vec!["factory-999".parse().unwrap()];
        assert!(task_shares_pr(
            &blocked_sibling,
            pr321,
            head,
            &repos,
            None,
            Some(&merging_id),
        ));
    }

    #[test]
    fn conflicting_review_note_records_fail_verdict_and_trail_context() {
        let url = "https://github.com/o/r/pull/331";
        let pr = PullRequest {
            url: url.to_owned(),
            state: PrState::Open,
            draft: true,
            base_ref: "main".to_owned(),
            head_ref: "task/agent-board-825".to_owned(),
            head_oid: "fcd5a5e01234567890abcdef".to_owned(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Conflict,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: Vec::new(),
            billing_refused_checks: Vec::new(),
        };
        let run_id: RunId = "run-73f3188c6bc3".parse().unwrap();
        let with_run = conflicting_review_note(url, &pr, Some(&run_id));
        assert_eq!(review_verdict(&with_run), Some(ReviewVerdict::Fail));
        assert!(with_run.contains("conflict rework"));
        assert!(with_run.contains("run-73f3188c6bc3"));
        assert!(with_run.contains(url));
        assert!(with_run.contains("fcd5a5e01234"));
        assert!(with_run.contains("CONFLICTING/DIRTY"));
        assert!(with_run.contains("`main`"));
        assert!(with_run.contains("`task/agent-board-825`"));

        let without_run = conflicting_review_note(url, &pr, None);
        assert_eq!(review_verdict(&without_run), Some(ReviewVerdict::Fail));
        assert!(!without_run.contains("(run "));
    }

    #[test]
    fn review_void_requires_dispatcher_provenance() {
        let me: AgentId = "dispatch:mac".parse().unwrap();
        let before = serde_json::json!([{
            "seq": 9, "at": "2026-11-08T11:00:00Z", "board": "factory", "actor": "t3:worker",
            "type": "task_updated", "task": "factory-7",
            "payload": {"from": "doing", "to": "review"},
        }]);
        let judge = note(
            1,
            "dispatch:mac",
            NoteKind::Note,
            &format!("{JUDGE_NOTE} thread j (agent t3:judge)"),
            "2026-11-08T11:30:00Z",
        );
        let pass = note(
            2,
            "t3:judge",
            NoteKind::Decision,
            "review: pass. LGTM\npr: https://github.com/o/r/pull/42",
            "2026-11-08T12:00:00Z",
        );

        // Without a prior pass: review: void from owner, judge, or unrelated agent must NOT
        // withdraw the task (stays Waits).
        for spoof_agent in ["t3:worker", "t3:judge", "t3:unrelated"] {
            let spoof_void = note(
                3,
                spoof_agent,
                NoteKind::Decision,
                "review: void. Unauthorized.",
                "2026-11-08T12:30:00Z",
            );
            assert_eq!(
                reviewed(
                    &detail(vec![judge.clone(), spoof_void.clone()], before.clone()),
                    &me
                ),
                Reviewed::Waits,
                "non-dispatcher ({spoof_agent}) review: void without prior pass must stay Waits"
            );

            // With a prior standing pass: non-dispatcher review: void must neither withdraw
            // nor shadow the standing pass.
            assert!(
                matches!(
                    reviewed(
                        &detail(vec![judge.clone(), pass.clone(), spoof_void], before.clone()),
                        &me
                    ),
                    Reviewed::Passed(n) if n.id == 2
                ),
                "non-dispatcher ({spoof_agent}) review: void must not void a standing pass"
            );
        }

        // Dispatcher's own review: void (same device or another device's dispatcher) withdraws.
        for dispatch_agent in ["dispatch:mac", "dispatch:other"] {
            let disp_void = note(
                4,
                dispatch_agent,
                NoteKind::Decision,
                "decision: review: void. Conflict.",
                "2026-11-08T12:45:00Z",
            );
            assert_eq!(
                reviewed(
                    &detail(vec![judge.clone(), pass.clone(), disp_void], before.clone()),
                    &me
                ),
                Reviewed::Withdrawn,
                "dispatcher ({dispatch_agent}) review: void must withdraw"
            );
        }

        // After-merge helpers also ignore non-dispatcher review: void notes.
        let am_pass = note(
            2,
            "t3:judge",
            NoteKind::Decision,
            "review: pass. LGTM\npr: https://github.com/o/r/pull/42\nafter merge: deploy/upgrade.sh --yes",
            "2026-11-08T12:00:00Z",
        );
        let ready = note(
            3,
            "dispatch:mac",
            NoteKind::Note,
            &format!("{AFTER_MERGE_READY_NOTE} (pass #2):\npr: https://github.com/o/r/pull/42"),
            "2026-11-08T12:10:00Z",
        );
        let spoof_void = note(
            4,
            "t3:unrelated",
            NoteKind::Decision,
            "review: void. Fake.",
            "2026-11-08T12:20:00Z",
        );
        let d_am = detail(
            vec![
                judge.clone(),
                am_pass.clone(),
                ready.clone(),
                spoof_void.clone(),
            ],
            before.clone(),
        );
        assert!(matches!(pending_after_merge_pass(&d_am), Some(n) if n.id == 2));
        assert_eq!(prior_after_merge_ready_notes(&d_am, 5).len(), 1);

        // Dispatcher void DOES clear pending_after_merge_pass and stops prior_after_merge_ready_notes.
        let disp_void = note(
            5,
            "dispatch:mac",
            NoteKind::Decision,
            "decision: review: void. Reopened.",
            "2026-11-08T12:25:00Z",
        );
        let d_am_voided = detail(vec![judge, am_pass, ready, disp_void], before);
        assert_eq!(pending_after_merge_pass(&d_am_voided), None);
        assert!(prior_after_merge_ready_notes(&d_am_voided, 6).is_empty());

        // task_shares_pr: non-dispatcher review: void must NOT stop SHA scan; dispatcher void DOES.
        let head = "abcdef1234567890abcdef1234567890abcdef12";
        let pr_url = "https://github.com/o/r/pull/42";
        let repos = ["github.com/o/r".to_owned()];
        let sha_note = note(
            1,
            "t3:worker",
            NoteKind::Note,
            "pushed commit abcdef123456",
            "2026-11-08T11:10:00Z",
        );
        let mut d_spoof_sha = detail(
            vec![sha_note.clone(), spoof_void],
            serde_json::json!([parked("2026-11-08T11:15:00Z")]),
        );
        d_spoof_sha.task.status = TaskStatus::Open;
        d_spoof_sha.task.owner = None;
        assert!(
            task_shares_pr(&d_spoof_sha, pr_url, head, &repos, None, None),
            "non-dispatcher review: void must not hide shared head SHA"
        );
        let disp_void_sha = note(
            2,
            "dispatch:mac",
            NoteKind::Decision,
            "decision: review: void. Reopened.",
            "2026-11-08T11:20:00Z",
        );
        let mut d_disp_sha = detail(
            vec![sha_note, disp_void_sha],
            serde_json::json!([parked("2026-11-08T11:15:00Z")]),
        );
        d_disp_sha.task.status = TaskStatus::Open;
        d_disp_sha.task.owner = None;
        assert!(
            !task_shares_pr(&d_disp_sha, pr_url, head, &repos, None, None),
            "dispatcher review: void must stop head SHA scan from prior round"
        );
    }

    #[tokio::test]
    async fn resolve_task_pr_ignores_unrelated_provenance_pr_and_preserves_own_and_explicit_prs() {
        use std::sync::Mutex;

        struct MapGh(Mutex<HashMap<String, PullRequest>>);

        impl Gh for MapGh {
            fn view<'a>(
                &'a self,
                _project: &'a Path,
                url: &'a str,
            ) -> BoxFuture<'a, Result<PullRequest>> {
                let found = self.0.lock().unwrap().get(url).cloned();
                let url = url.to_owned();
                Box::pin(
                    async move { found.ok_or_else(|| anyhow::anyhow!("unknown test PR {url}")) },
                )
            }

            fn ready<'a>(&'a self, _project: &'a Path, _pr: &'a str) -> BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }

            fn update_branch<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
            ) -> BoxFuture<'a, Result<Updated>> {
                Box::pin(async { Ok(Updated::Done) })
            }

            fn merge<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
                _head: &'a str,
            ) -> BoxFuture<'a, Result<MergeSubmit>> {
                Box::pin(async { Ok(MergeSubmit::Submitted) })
            }
        }

        let make_pr = |url: &str, head_ref: &str| PullRequest {
            url: url.to_owned(),
            state: PrState::Open,
            draft: true,
            base_ref: "main".to_owned(),
            head_ref: head_ref.to_owned(),
            head_oid: "1111111111111111111111111111111111111111".to_owned(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: Vec::new(),
            billing_refused_checks: Vec::new(),
        };

        let pr_other = "https://github.com/example/infra/pull/138";
        let pr_own = "https://github.com/example/infra/pull/140";
        let pr_own_ts = "https://github.com/example/infra/pull/141";
        let pr_custom = "https://github.com/example/infra/pull/142";
        let pr_non_board_task_branch = "https://github.com/example/infra/pull/143";
        let gh = MapGh(Mutex::new(HashMap::from([
            (pr_other.to_owned(), make_pr(pr_other, "task/infra-205")),
            (pr_own.to_owned(), make_pr(pr_own, "task/infra-101")),
            (
                pr_own_ts.to_owned(),
                make_pr(pr_own_ts, "task/infra-101-20261124-120000"),
            ),
            (pr_custom.to_owned(), make_pr(pr_custom, "feat/reboot-fix")),
            (
                pr_non_board_task_branch.to_owned(),
                make_pr(pr_non_board_task_branch, "task/issue-42"),
            ),
        ])));
        let repos = ["github.com/example/infra".to_owned()];
        let task_id: TaskId = "infra-101".parse().unwrap();
        let project = Path::new(".");

        let make_detail = |notes: Vec<Note>, evidence: Vec<board_proto::Evidence>| {
            let mut d = detail(notes, serde_json::json!([]));
            d.task.id = task_id.clone();
            d.task.board = "infra".parse().unwrap();
            d.evidence = evidence;
            d
        };

        // 1. Exact bug scenario (board-feedback-1317): no-PR task cites another task's PR URL
        //    as provenance in a free-form worker note -> ignored (`ResolvedTaskPr::None`).
        let provenance = note(
            1,
            "t3:worker",
            NoteKind::Note,
            "Reboot verified on board-host (6.12.118+deb13-amd64, infra-205 note #12420, PR https://github.com/example/infra/pull/138).",
            "2026-11-24T10:00:00Z",
        );
        let d_prov = make_detail(vec![provenance.clone()], Vec::new());
        let cands = noted_pr_candidates(&d_prov, &repos);
        assert_eq!(
            cands,
            vec![NotedPrCandidate {
                url: pr_other.to_owned(),
                source: NotedPrSource::FreeForm,
            }]
        );
        assert!(matches!(
            resolve_task_pr(&gh, project, &task_id, &cands).await,
            ResolvedTaskPr::None
        ));

        // 2. Task has its own PR in an earlier free-form note and a later note citing another
        //    task's PR -> skips infra-205's PR and selects infra-101's own PR.
        let own_note = note(
            1,
            "t3:worker",
            NoteKind::Note,
            "Opened draft PR https://github.com/example/infra/pull/140",
            "2026-11-24T09:50:00Z",
        );
        let d_both = make_detail(vec![own_note, provenance.clone()], Vec::new());
        let cands = noted_pr_candidates(&d_both, &repos);
        match resolve_task_pr(&gh, project, &task_id, &cands).await {
            ResolvedTaskPr::Found { url, pr } => {
                assert_eq!(url, pr_own);
                assert_eq!(pr.head_ref, "task/infra-101");
            }
            other => panic!("expected own PR, got {other:?}"),
        }

        // 3. Single free-form note citing both own PR (timestamp-suffixed branch) and another
        //    task's PR after it -> skips the other task's PR and selects own PR.
        let combined = note(
            2,
            "t3:worker",
            NoteKind::Note,
            "Opened https://github.com/example/infra/pull/141 (after infra-205 PR https://github.com/example/infra/pull/138).",
            "2026-11-24T10:05:00Z",
        );
        let d_combined = make_detail(vec![combined], Vec::new());
        let cands = noted_pr_candidates(&d_combined, &repos);
        match resolve_task_pr(&gh, project, &task_id, &cands).await {
            ResolvedTaskPr::Found { url, .. } => assert_eq!(url, pr_own_ts),
            other => panic!("expected own timestamp-suffixed PR, got {other:?}"),
        }

        // 4. Explicit `pr: <url>` (case-insensitive) accepts a shared PR even when head_ref
        //    names another task, and ignores provenance prose URLs in the same note.
        let explicit_note = note(
            3,
            "t3:worker",
            NoteKind::Note,
            "Shared with infra-205.\nPR: https://github.com/example/infra/pull/138\nSee also https://github.com/example/infra/pull/142",
            "2026-11-24T10:10:00Z",
        );
        let d_explicit = make_detail(vec![explicit_note], Vec::new());
        let cands = noted_pr_candidates(&d_explicit, &repos);
        assert_eq!(
            cands,
            vec![NotedPrCandidate {
                url: pr_other.to_owned(),
                source: NotedPrSource::Explicit,
            }]
        );
        match resolve_task_pr(&gh, project, &task_id, &cands).await {
            ResolvedTaskPr::Found { url, .. } => assert_eq!(url, pr_other),
            other => panic!("expected explicit shared PR, got {other:?}"),
        }

        // 5. Structured `EvidenceKind::Pr` accepts the associated PR even when head_ref names
        //    another task.
        let ev = board_proto::Evidence {
            kind: EvidenceKind::Pr,
            value: pr_other.to_owned(),
            exit_code: None,
            agent: "t3:worker".parse().unwrap(),
            at: "2026-11-24T10:15:00Z".parse().unwrap(),
        };
        let d_ev = make_detail(vec![provenance], vec![ev]);
        let cands = noted_pr_candidates(&d_ev, &repos);
        assert_eq!(cands[0].source, NotedPrSource::Explicit);
        match resolve_task_pr(&gh, project, &task_id, &cands).await {
            ResolvedTaskPr::Found { url, .. } => assert_eq!(url, pr_other),
            other => panic!("expected structured PR evidence, got {other:?}"),
        }

        // 6. Custom non-task head branch and non-board `task/<label>-<num>` branch in
        //    free-form notes are preserved.
        let custom_note = note(
            4,
            "t3:worker",
            NoteKind::Note,
            "Opened PR https://github.com/example/infra/pull/142",
            "2026-11-24T10:20:00Z",
        );
        let d_custom = make_detail(vec![custom_note], Vec::new());
        let cands = noted_pr_candidates(&d_custom, &repos);
        match resolve_task_pr(&gh, project, &task_id, &cands).await {
            ResolvedTaskPr::Found { url, .. } => assert_eq!(url, pr_custom),
            other => panic!("expected custom-branch PR, got {other:?}"),
        }
        let non_board_note = note(
            5,
            "t3:worker",
            NoteKind::Note,
            "Opened PR https://github.com/example/infra/pull/143",
            "2026-11-24T10:22:00Z",
        );
        let d_non_board = make_detail(vec![non_board_note], Vec::new());
        let cands = noted_pr_candidates(&d_non_board, &repos);
        match resolve_task_pr(&gh, project, &task_id, &cands).await {
            ResolvedTaskPr::Found { url, .. } => assert_eq!(url, pr_non_board_task_branch),
            other => panic!("expected non-board task/issue-42 PR, got {other:?}"),
        }

        // 7. Non-work verdict decision notes citing a PR are skipped completely.
        let verdict_note = note(
            5,
            "t3:verdict",
            NoteKind::Decision,
            "verdict: accept (p3). Distinct from https://github.com/example/infra/pull/142.",
            "2026-11-24T10:25:00Z",
        );
        let d_verdict = make_detail(vec![verdict_note], Vec::new());
        assert!(noted_pr_candidates(&d_verdict, &repos).is_empty());
    }

    #[tokio::test]
    async fn advance_pr_defers_unknown_mergeability_without_charging_hold_or_voiding() {
        struct PanicGh;

        impl Gh for PanicGh {
            fn view<'a>(
                &'a self,
                _project: &'a Path,
                _url: &'a str,
            ) -> BoxFuture<'a, Result<PullRequest>> {
                panic!("unexpected gh.view call")
            }

            fn ready<'a>(&'a self, _project: &'a Path, _pr: &'a str) -> BoxFuture<'a, Result<()>> {
                panic!("unexpected gh.ready call")
            }

            fn update_branch<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
            ) -> BoxFuture<'a, Result<Updated>> {
                panic!("unexpected gh.update_branch call")
            }

            fn merge<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
                _head: &'a str,
            ) -> BoxFuture<'a, Result<MergeSubmit>> {
                panic!("unexpected gh.merge call")
            }
        }

        let agent: AgentId = "dispatch:test".parse().unwrap();
        let client = Client::new("http://127.0.0.1:9", "tok".into(), None, None).unwrap();
        let url = "https://github.com/o/r/pull/284";
        let head = "c15d7b41b96fbfa34dc88752c9026807991baefc";
        let d = detail(Vec::new(), serde_json::json!([]));
        let mut merges = BTreeMap::new();
        let t0 = chrono::DateTime::parse_from_rfc3339("2026-12-25T05:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let mut merge = Merge::new(t0);

        let make_unknown_pr = |checks: Checks| PullRequest {
            url: url.to_owned(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/acme-101".to_owned(),
            head_oid: head.to_owned(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Unknown,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks,
            passed_checks: Vec::new(),
            billing_refused_checks: Vec::new(),
        };

        // 1. Transient Unknown + Checks::Passed defers cleanly under UnknownMergeable
        //    (never charging MergeWaits) while still bounding persistent UNKNOWN by
        //    PR_HOLD_WAIT.
        let outcome = advance_pr(
            &agent,
            &client,
            &PanicGh,
            Path::new("."),
            &d,
            url,
            make_unknown_pr(Checks::Passed),
            &mut merges,
            &mut merge,
            t0,
        )
        .await
        .unwrap();
        match outcome {
            AdvanceOutcome::Deferred { reason, head_sha } => {
                assert_eq!(reason, MERGE_REASON_COMPUTING_MERGEABILITY);
                assert_eq!(head_sha.as_deref(), Some(head));
            }
            _ => panic!("expected Deferred on transient Unknown"),
        }
        assert_eq!(
            merge.hold.as_ref().map(|h| h.kind),
            Some(MergeHoldKind::UnknownMergeable),
            "transient Unknown must track UnknownMergeable, never MergeWaits"
        );

        // 2. Within PR_HOLD_WAIT, Unknown + Checks::Failed also defers cleanly without
        //    calling client/gh or posting a premature finding note.
        let outcome = advance_pr(
            &agent,
            &client,
            &PanicGh,
            Path::new("."),
            &d,
            url,
            make_unknown_pr(Checks::Failed(vec!["validate".into()])),
            &mut merges,
            &mut merge,
            t0 + PR_HOLD_WAIT - TimeDelta::seconds(1),
        )
        .await
        .unwrap();
        match outcome {
            AdvanceOutcome::Deferred { reason, head_sha } => {
                assert_eq!(reason, MERGE_REASON_COMPUTING_MERGEABILITY);
                assert_eq!(head_sha.as_deref(), Some(head));
            }
            _ => panic!("expected Deferred on transient Unknown with failed checks"),
        }
        assert_eq!(
            merge.hold.as_ref().map(|h| (h.kind, h.since)),
            Some((MergeHoldKind::UnknownMergeable, t0)),
            "consecutive Unknown polls must keep the original UnknownMergeable hold timestamp"
        );

        // 3. Persistent Unknown reaching PR_HOLD_WAIT hits the upper bound and attempts to
        //    reopen (failing only on the dummy Client HTTP call in this unit test).
        let err = advance_pr(
            &agent,
            &client,
            &PanicGh,
            Path::new("."),
            &d,
            url,
            make_unknown_pr(Checks::Passed),
            &mut merges,
            &mut merge,
            t0 + PR_HOLD_WAIT,
        )
        .await
        .expect_err("persistent Unknown at PR_HOLD_WAIT must attempt reopen_passed_task");
        assert!(
            !err.to_string().is_empty(),
            "expected reopen client error at PR_HOLD_WAIT"
        );
    }

    #[test]
    fn within_ci_wait_and_branch_update_anchor_are_bounded() {
        let t0: Timestamp = "2026-12-25T10:00:00Z".parse().unwrap();
        let cap = REVIEW_CI_WAIT;
        assert!(within_ci_wait(t0, t0, cap));
        assert!(within_ci_wait(t0, t0 + cap - TimeDelta::seconds(1), cap));
        assert!(!within_ci_wait(t0, t0 + cap, cap));
        assert!(!within_ci_wait(t0, t0, TimeDelta::zero()));

        // Without a branch-update event, anchor is `parked_at`.
        let mut d = detail(
            Vec::new(),
            serde_json::json!([
                {
                    "seq": 1,
                    "at": "2026-12-25T10:00:00Z",
                    "actor": "t3:w",
                    "type": "task_updated",
                    "task": "factory-1",
                    "payload": { "from": "doing", "to": "review" }
                }
            ]),
        );
        assert_eq!(review_ci_wait_anchor(&d, cap), t0);

        // A deterministic branch update at +10m (recorded as `run_cancelled` by board-server)
        // extends anchor to +10m (giving fresh CI up to +25m), capped at `parked_at + cap`
        // (+15m -> max +30m) so repeated base moves never deadlock.
        d.history.push(board_proto::Event {
            seq: 2,
            at: t0 + TimeDelta::minutes(10),
            board: Some("factory".parse().unwrap()),
            actor: "server".to_owned(),
            event_type: EventType::RunCancelled,
            task: Some("factory-1".parse().unwrap()),
            payload: serde_json::json!({
                "reason": "updated behind PR branch https://github.com/o/r/pull/1 from `main`"
            }),
        });
        assert_eq!(review_ci_wait_anchor(&d, cap), t0 + TimeDelta::minutes(10));
        d.history.push(board_proto::Event {
            seq: 3,
            at: t0 + TimeDelta::minutes(22),
            board: Some("factory".parse().unwrap()),
            actor: "server".to_owned(),
            event_type: EventType::RunUpdated,
            task: Some("factory-1".parse().unwrap()),
            payload: serde_json::json!({
                "reason": "updated behind PR branch https://github.com/o/r/pull/1 from `main`"
            }),
        });
        assert_eq!(
            review_ci_wait_anchor(&d, cap),
            t0 + cap,
            "repeated branch updates must clamp anchor at parked_at + cap"
        );
    }

    #[test]
    fn failed_checks_review_note_records_checks_pr_url_head_oid_and_fail_verdict() {
        let pr = PullRequest {
            url: "https://github.com/o/r/pull/77".to_owned(),
            state: PrState::Open,
            draft: true,
            base_ref: "main".to_owned(),
            head_ref: "task/factory-77".to_owned(),
            head_oid: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Waits,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Failed(vec!["rust".into(), "CodeQL".into()]),
            passed_checks: Vec::new(),
            billing_refused_checks: Vec::new(),
        };
        let note_text = failed_checks_review_note(
            &pr.url,
            &pr,
            &["rust".to_owned(), "CodeQL".to_owned()],
            None,
        );
        assert_eq!(review_verdict(&note_text), Some(ReviewVerdict::Fail));
        assert!(note_text.contains("https://github.com/o/r/pull/77"));
        assert!(note_text.contains("0123456789abcdef0123456789abcdef01234567"));
        assert!(note_text.contains("rust, CodeQL"));
        assert!(note_text.contains("`task/factory-77`"));
    }

    #[test]
    fn tier0_review_fast_path_enforces_every_gate_and_exclusion() {
        use crate::daemon::prepack::DiffLineCounts;

        let dispatch: AgentId = "dispatch:mac-pro".parse().unwrap();
        let repos = vec!["github.com/o/r".to_owned()];
        let fleet: Vec<DeviceName> = vec![
            "laptop-pro".parse().unwrap(),
            "laptop-air".parse().unwrap(),
            "board-server".parse().unwrap(),
            "worker-host".parse().unwrap(),
        ];
        let head = "abcdef0123456789abcdef0123456789abcdef01";

        let base_detail = || {
            let mut d = detail(Vec::new(), serde_json::json!([]));
            d.task.status = TaskStatus::Review;
            d.task.owner = Some("claude:worker".parse().unwrap());
            d.task.size = Some(TaskSize::Xs);
            d.task.title = "Fix typo in error message".to_owned();
            d.task.body = "Tighten formatting in render helper".to_owned();
            d.task.acceptance = "cargo test --workspace passes".to_owned();
            d
        };
        let base_pr = || PullRequest {
            url: "https://github.com/o/r/pull/42".to_owned(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/factory-1".to_owned(),
            head_oid: head.to_owned(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: vec!["rust".to_owned(), "CodeQL".to_owned()],
            billing_refused_checks: Vec::new(),
        };
        fn make_diff<'a>(files: &'a [String], add: usize, del: usize) -> Tier0DiffSummary<'a> {
            Tier0DiffSummary {
                changed_files: files,
                files_truncated: false,
                line_counts: Some(DiffLineCounts {
                    additions: add,
                    deletions: del,
                }),
                diff_stat: Some(
                    " crates/board/src/render.rs | 4 ++--\n 1 file changed, 2 insertions(+), 2 deletions(-)",
                ),
                head_oid_verified: true,
            }
        }

        // 1. Happy path: xs code PR with <= 40 lines, <= 2 files, green CI, MergeState::Clean.
        let d = base_detail();
        let pr = base_pr();
        let files_xs = vec!["crates/board/src/render.rs".to_owned()];
        let diff_xs = make_diff(&files_xs, 20, 20); // exact 40-line boundary
        match evaluate_tier0_review_fast_path(
            &d,
            &repos,
            &[],
            Some(&fleet),
            Some(&pr),
            &diff_xs,
            &dispatch,
        ) {
            Tier0Decision::Pass(ev) => {
                assert_eq!(ev.basis, Tier0Basis::XsSize);
                assert_eq!(ev.pr_url, pr.url);
                assert_eq!(ev.head_oid, head);
                assert_eq!(ev.additions, 20);
                assert_eq!(ev.deletions, 20);
                assert_eq!(ev.passed_checks, vec!["rust", "CodeQL"]);
            }
            other => panic!("expected Tier0 Pass on boundary xs PR, got {other:?}"),
        }

        // 1b. Happy path: draft PR that GitHub reports mergeable + DRAFT (not BLOCKED).
        let mut draft_ok = base_pr();
        draft_ok.draft = true;
        draft_ok.merge_state = MergeState::Waits;
        draft_ok.draft_mergeable = true;
        assert!(matches!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&draft_ok),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Pass(_)
        ));

        // 1c. Happy path: size == M docs-only PR (README.md + docs/notes.txt, 2 files, <= 40 LOC).
        let mut d_docs = base_detail();
        d_docs.task.size = Some(TaskSize::M);
        d_docs.task.title = "Clarify quickstart docs".to_owned();
        let files_docs = vec!["README.md".to_owned(), "docs/notes.txt".to_owned()];
        let diff_docs = make_diff(&files_docs, 15, 5);
        match evaluate_tier0_review_fast_path(
            &d_docs,
            &repos,
            &[],
            Some(&fleet),
            Some(&pr),
            &diff_docs,
            &dispatch,
        ) {
            Tier0Decision::Pass(ev) => assert_eq!(ev.basis, Tier0Basis::DocsOnly),
            other => panic!("expected Tier0 Pass on docs-only PR, got {other:?}"),
        }

        // 2. Exclusions: prompts/ and agent instruction files NEVER auto-pass Tier 0.
        for prompt_path in [
            "prompts/judges/review.md",
            "prompt/worker.md",
            "t3code/sweep.prompt.md",
            "AGENTS.md",
            "CLAUDE.md",
            "GEMINI.md",
        ] {
            let f = vec![prompt_path.to_owned()];
            let diff = make_diff(&f, 2, 1);
            assert_eq!(
                evaluate_tier0_review_fast_path(
                    &d,
                    &repos,
                    &[],
                    Some(&fleet),
                    Some(&pr),
                    &diff,
                    &dispatch
                ),
                Tier0Decision::Skip("excluded_path"),
                "prompt path {prompt_path} must be excluded from Tier 0"
            );
        }

        // 3. Exclusions: manifests, lockfiles, .github/, hooks/, dispatch.rs, auth, migrations/, deploy/.
        for bad_path in [
            "Cargo.toml",
            "Cargo.lock",
            "package.json",
            "web/bun.lock",
            "requirements.txt",
            ".github/dependabot.yml",
            ".github/workflows/ci.yml",
            "hooks/guard-pr-merge.sh",
            "crates/board/src/hook.rs",
            "crates/board-server/src/ops/dispatch.rs",
            "crates/board-server/src/auth.rs",
            "crates/board-server/migrations/001_init.sql",
            "deploy/upgrade.sh",
            "deploy/README.md",
        ] {
            let f = vec![bad_path.to_owned()];
            let diff = make_diff(&f, 2, 1);
            let res = evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff,
                &dispatch,
            );
            assert!(
                matches!(
                    res,
                    Tier0Decision::Skip("security_sensitive" | "excluded_path")
                ),
                "sensitive/manifest path {bad_path} must be excluded from Tier 0, got {res:?}"
            );
        }

        // 4. Size limits: >40 changed lines or >2 changed files or truncated/binary/unverified.
        let diff_41 = make_diff(&files_xs, 21, 20);
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_41,
                &dispatch
            ),
            Tier0Decision::Skip("too_many_lines")
        );
        let files_3 = vec!["a.rs".into(), "b.rs".into(), "c.rs".into()];
        let diff_3 = make_diff(&files_3, 3, 0);
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_3,
                &dispatch,
            ),
            Tier0Decision::Skip("too_many_files")
        );
        let mut diff_trunc = make_diff(&files_xs, 2, 1);
        diff_trunc.files_truncated = true;
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_trunc,
                &dispatch
            ),
            Tier0Decision::Skip("diff_truncated_or_unverified")
        );
        let mut diff_unverified = make_diff(&files_xs, 2, 1);
        diff_unverified.head_oid_verified = false;
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_unverified,
                &dispatch
            ),
            Tier0Decision::Skip("diff_truncated_or_unverified")
        );
        let mut diff_bin = make_diff(&files_xs, 2, 1);
        diff_bin.line_counts = None;
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_bin,
                &dispatch
            ),
            Tier0Decision::Skip("diff_empty_or_binary")
        );

        // 5. Checks::None (empty passed_checks) and non-Clean merge states NEVER auto-pass.
        let mut pr_no_checks = base_pr();
        pr_no_checks.passed_checks.clear();
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr_no_checks),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("no_passing_checks")
        );
        let mut pr_pending = base_pr();
        pr_pending.checks = Checks::Pending;
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr_pending),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("no_passing_checks")
        );
        for bad_state in [
            MergeState::Waits,
            MergeState::Behind,
            MergeState::Conflict,
            MergeState::Unknown,
        ] {
            let mut pr_bad = base_pr();
            pr_bad.merge_state = bad_state;
            assert_eq!(
                evaluate_tier0_review_fast_path(
                    &d,
                    &repos,
                    &[],
                    Some(&fleet),
                    Some(&pr_bad),
                    &diff_xs,
                    &dispatch
                ),
                Tier0Decision::Skip("merge_state_not_clean"),
                "merge_state={bad_state:?} must fail Tier 0"
            );
        }
        // Draft PR with BLOCKED/UNKNOWN (`draft_mergeable == false`) must fail Tier 0.
        let mut pr_draft_blocked = base_pr();
        pr_draft_blocked.draft = true;
        pr_draft_blocked.merge_state = MergeState::Waits;
        pr_draft_blocked.draft_mergeable = false;
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr_draft_blocked),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("merge_state_not_clean")
        );
        let mut pr_req_rev = base_pr();
        pr_req_rev.review_decision = ReviewDecision::ReviewRequired;
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr_req_rev),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("review_decision_blocked")
        );

        // 6. pr: none, open finding, prior review: fail, after merge:, Revisit:/climb:, live-host.
        let mut d_pr_none = base_detail();
        d_pr_none.notes.push(note(
            1,
            "claude:worker",
            NoteKind::Note,
            "pr: none",
            "2026-12-25T10:00:00Z",
        ));
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d_pr_none,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("pr_none")
        );

        let mut d_finding = base_detail();
        d_finding.notes.push(note(
            1,
            "t3:rev",
            NoteKind::Finding,
            "finding: edge case",
            "2026-12-25T10:00:00Z",
        ));
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d_finding,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("prior_fail_or_finding")
        );

        let mut d_fail = base_detail();
        d_fail.notes.push(note(
            1,
            "t3:rev",
            NoteKind::Decision,
            "decision: review: fail. Needs test.",
            "2026-12-25T10:00:00Z",
        ));
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d_fail,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("prior_fail_or_finding")
        );

        let mut d_after = base_detail();
        d_after.task.acceptance = "after merge: check service health".to_owned();
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d_after,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("after_merge_check")
        );

        for title in [
            "Revisit: check rate limit",
            "Proposal: Revisit: stale cache",
            "climb: polish dashboard layout",
            "ui-climb: tighten header spacing",
        ] {
            let mut d_rc = base_detail();
            d_rc.task.title = title.to_owned();
            assert_eq!(
                evaluate_tier0_review_fast_path(
                    &d_rc,
                    &repos,
                    &[],
                    Some(&fleet),
                    Some(&pr),
                    &diff_xs,
                    &dispatch
                ),
                Tier0Decision::Skip("revisit_or_climb"),
                "title {title:?} must fail Tier 0"
            );
        }

        for acc in [
            "Run ssh check on host",
            "Confirm service runs on board-server",
            "Restart daemon on worker-host",
            "Deploy updated binary",
            "Install CLI tool locally",
            "Verify on staging host",
            "Check plist on Pro",
            "Check plist on Air",
        ] {
            let mut d_live = base_detail();
            d_live.task.acceptance = acc.to_owned();
            assert_eq!(
                evaluate_tier0_review_fast_path(
                    &d_live,
                    &repos,
                    &[],
                    Some(&fleet),
                    Some(&pr),
                    &diff_xs,
                    &dispatch
                ),
                Tier0Decision::Skip("live_host_acceptance"),
                "acceptance {acc:?} must fail Tier 0"
            );
        }
        // Non-matching lookalike words ("project", "pair", "said") must NOT false-positive.
        let mut d_safe_words = base_detail();
        d_safe_words.task.acceptance =
            "Project pair logic handles what the user said cleanly; cargo test passes".to_owned();
        assert!(matches!(
            evaluate_tier0_review_fast_path(
                &d_safe_words,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Pass(_)
        ));

        // 6b. Transient list_devices() failure (`fleet_devices: None`) must fail closed whenever
        // acceptance is non-empty, while empty acceptance still allows Tier 0 pass.
        let mut d_fleet_acc = base_detail();
        d_fleet_acc.task.acceptance = "Check plist on Pro".to_owned();
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d_fleet_acc,
                &repos,
                &[],
                None,
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("fleet_devices_unavailable")
        );
        let mut d_kw_acc = base_detail();
        d_kw_acc.task.acceptance = "Run ssh check on host".to_owned();
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d_kw_acc,
                &repos,
                &[],
                None,
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("live_host_acceptance")
        );
        let mut d_empty_acc = base_detail();
        d_empty_acc.task.acceptance.clear();
        assert!(matches!(
            evaluate_tier0_review_fast_path(
                &d_empty_acc,
                &repos,
                &[],
                None,
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Pass(_)
        ));

        // 7. Non-xs code PR fails Tier 0.
        let mut d_small = base_detail();
        d_small.task.size = Some(TaskSize::S);
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d_small,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("not_xs_or_docs_only")
        );

        // 8. Device capabilities from either board.requires or task.requires skip Tier 0,
        // while non-device board requirements (e.g. os:macos) still allow Tier 0 pass.
        let board_device_req = vec!["device:laptop-air".to_owned()];
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &board_device_req,
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("device_targeted")
        );
        let board_mixed_req = vec!["os:macos".to_owned(), "device:laptop-air".to_owned()];
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &board_mixed_req,
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("device_targeted")
        );
        let board_non_device_req = vec!["os:macos".to_owned()];
        assert!(matches!(
            evaluate_tier0_review_fast_path(
                &d,
                &repos,
                &board_non_device_req,
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Pass(_)
        ));
        let mut d_task_device = base_detail();
        d_task_device.task.requires = vec!["device:laptop-air".to_owned()];
        assert_eq!(
            evaluate_tier0_review_fast_path(
                &d_task_device,
                &repos,
                &[],
                Some(&fleet),
                Some(&pr),
                &diff_xs,
                &dispatch
            ),
            Tier0Decision::Skip("device_targeted")
        );
    }

    #[test]
    fn tier0_review_pass_note_parses_as_valid_pass_with_pr_head_checks_and_diff_stat() {
        let ev = Tier0PassEvidence {
            basis: Tier0Basis::XsSize,
            pr_url: "https://github.com/o/r/pull/42".to_owned(),
            head_oid: "abcdef0123456789abcdef0123456789abcdef01".to_owned(),
            changed_files: vec!["crates/board/src/render.rs".to_owned()],
            additions: 3,
            deletions: 1,
            passed_checks: vec!["rust".to_owned(), "web".to_owned()],
            diff_stat: Some(
                " crates/board/src/render.rs | 4 ++--\n 1 file changed, 3 insertions(+), 1 deletion(-)"
                    .to_owned(),
            ),
        };
        let run_id: RunId = "run-tier0abc123".parse().unwrap();
        let text = tier0_review_pass_note(&ev, Some(&run_id));
        assert_eq!(review_verdict(&text), Some(ReviewVerdict::Pass));
        assert!(text.contains(TIER0_PASS_MARKER), "{text}");
        assert!(text.contains("rust, web"), "{text}");
        assert!(text.contains(&ev.head_oid), "{text}");
        assert!(text.contains("crates/board/src/render.rs"), "{text}");
        assert!(text.contains("run-tier0abc123"), "{text}");
        assert!(after_merge_checks(&text).is_empty(), "{text}");
        let n = note(
            10,
            "dispatch:mac-pro",
            NoteKind::Decision,
            &text,
            "2026-12-25T10:00:00Z",
        );
        assert_eq!(passed_head(&n).as_deref(), Some(ev.head_oid.as_str()));
        let d = detail(vec![n.clone()], serde_json::json!([]));
        assert_eq!(
            passed_pr(&d, &n, &["github.com/o/r".to_owned()]),
            PassedPr::Url(ev.pr_url.clone())
        );
        let checks = passed_checks(&text);
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].exit_code, Some(0));
    }

    fn init_patch_id_test_repo(dir: &Path) -> (PathBuf, impl Fn(&Path, &[&str]) -> String) {
        let origin = dir.join("origin.git");
        let work = dir.join("repo");
        std::fs::create_dir_all(&origin).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        let run_git = |cwd: &Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .output()
                .expect("git");
            assert!(
                out.status.success(),
                "git {:?} in {} failed: {}",
                args,
                cwd.display(),
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        run_git(&origin, &["init", "--bare", "-b", "main"]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        std::fs::create_dir_all(work.join("src")).unwrap();
        let base_lib = (1..=30)
            .map(|i| format!("pub fn line_{i}() -> i32 {{ {i} }}\n"))
            .collect::<String>();
        std::fs::write(work.join("src/lib.rs"), base_lib).unwrap();
        std::fs::write(work.join("src/other.rs"), "pub fn other() -> i32 { 0 }\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "initial base"]);
        run_git(&work, &["push", "-u", "origin", "main"]);
        (work, run_git)
    }

    #[tokio::test]
    async fn verify_clean_rebase_patch_id_covers_clean_merge_shifts_conflicts_and_non_merge_commits()
     {
        let dir = tempfile::tempdir().unwrap();
        let (work, run_git) = init_patch_id_test_repo(dir.path());

        // Create PR branch editing line 25 of src/lib.rs -> H1.
        run_git(&work, &["checkout", "-b", "task/factory-1", "main"]);
        let orig = std::fs::read_to_string(work.join("src/lib.rs")).unwrap();
        let pr_lib = orig.replace(
            "pub fn line_25() -> i32 { 25 }",
            "pub fn line_25() -> i32 { 250 }",
        );
        std::fs::write(work.join("src/lib.rs"), &pr_lib).unwrap();
        run_git(&work, &["add", "src/lib.rs"]);
        run_git(&work, &["commit", "-m", "feat: update line_25"]);
        let h1 = run_git(&work, &["rev-parse", "HEAD"]);
        run_git(&work, &["push", "-u", "origin", "task/factory-1"]);

        // Advance origin/main with both an unrelated file edit AND a top-of-file insertion
        // that shifts line numbers in src/lib.rs without conflicting.
        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("src/other.rs"), "pub fn other() -> i32 { 42 }\n").unwrap();
        let shifted_main =
            format!("// banner 1\n// banner 2\n// banner 3\n// banner 4\n// banner 5\n{orig}");
        std::fs::write(work.join("src/lib.rs"), &shifted_main).unwrap();
        run_git(&work, &["add", "."]);
        run_git(
            &work,
            &["commit", "-m", "main: add banner and update other"],
        );
        run_git(&work, &["push", "origin", "main"]);

        // 1. Clean merge of origin/main into PR branch -> H2: identical patch-id!
        run_git(&work, &["checkout", "task/factory-1"]);
        run_git(&work, &["merge", "--no-edit", "origin/main"]);
        let h2 = run_git(&work, &["rev-parse", "HEAD"]);
        run_git(&work, &["push", "origin", "task/factory-1"]);

        let m1 = match verify_clean_rebase_patch_id(&work, "main", &h1, &h2).await {
            PatchIdCarryoverCheck::Equivalent(m) => m,
            other => panic!("expected Equivalent for clean origin/main merge, got {other:?}"),
        };
        assert_eq!(m1.old_head, h1);
        assert_eq!(m1.new_head, h2);
        assert_eq!(m1.merge_commits, 1);
        assert_eq!(m1.patch_id.len(), 40);

        // Same head must skip (requires strict advancement H1 -> H2).
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h1).await,
            PatchIdCarryoverCheck::Skip("same_head")
        );

        // 2. Second sequential clean merge of origin/main -> H3: still identical patch-id!
        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("src/extra.rs"), "pub const EXTRA: usize = 1;\n").unwrap();
        run_git(&work, &["add", "src/extra.rs"]);
        run_git(&work, &["commit", "-m", "main: add extra.rs"]);
        run_git(&work, &["push", "origin", "main"]);

        run_git(&work, &["checkout", "task/factory-1"]);
        run_git(&work, &["merge", "--no-edit", "origin/main"]);
        let h3 = run_git(&work, &["rev-parse", "HEAD"]);
        let m2 = match verify_clean_rebase_patch_id(&work, "main", &h1, &h3).await {
            PatchIdCarryoverCheck::Equivalent(m) => m,
            other => panic!("expected Equivalent for 2nd clean merge, got {other:?}"),
        };
        assert_eq!(m2.merge_commits, 2);
        assert_eq!(m2.patch_id, m1.patch_id);

        // 3. New non-merge commit on top of H3 -> MUST skip ("non_merge_commit_in_range").
        run_git(&work, &["checkout", "-b", "branch-non-merge", &h3]);
        std::fs::write(work.join("src/new_file.rs"), "pub fn extra() {}\n").unwrap();
        run_git(&work, &["add", "src/new_file.rs"]);
        run_git(&work, &["commit", "-m", "feat: extra commit"]);
        let h_non_merge = run_git(&work, &["rev-parse", "HEAD"]);
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_non_merge).await,
            PatchIdCarryoverCheck::Skip("non_merge_commit_in_range")
        );

        // 4. Conflict resolution / evil merge editing a hunk inside the merge commit ->
        //    MUST skip ("patch_id_mismatch").
        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("src/extra.rs"), "pub const EXTRA: usize = 2;\n").unwrap();
        run_git(&work, &["add", "src/extra.rs"]);
        run_git(&work, &["commit", "-m", "main: bump extra"]);
        run_git(&work, &["push", "origin", "main"]);

        run_git(&work, &["checkout", "-b", "branch-evil-merge", &h3]);
        run_git(&work, &["merge", "--no-commit", "--no-ff", "origin/main"]);
        let edited = std::fs::read_to_string(work.join("src/lib.rs"))
            .unwrap()
            .replace(
                "pub fn line_25() -> i32 { 250 }",
                "pub fn line_25() -> i32 { 999 }",
            );
        std::fs::write(work.join("src/lib.rs"), edited).unwrap();
        run_git(&work, &["add", "src/lib.rs"]);
        run_git(&work, &["commit", "-m", "merge origin/main with hunk edit"]);
        let h_evil = run_git(&work, &["rev-parse", "HEAD"]);
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_evil).await,
            PatchIdCarryoverCheck::Skip("patch_id_mismatch")
        );

        // 5. Merging a non-base foreign branch -> MUST skip ("merge_parent_not_from_base").
        run_git(&work, &["checkout", "-b", "foreign-feat", "main"]);
        std::fs::write(work.join("src/foreign.rs"), "pub fn sneaky() {}\n").unwrap();
        run_git(&work, &["add", "src/foreign.rs"]);
        run_git(&work, &["commit", "-m", "foreign commit"]);
        let foreign_sha = run_git(&work, &["rev-parse", "HEAD"]);

        run_git(&work, &["checkout", "-b", "branch-foreign-merge", &h3]);
        run_git(&work, &["merge", "--no-edit", &foreign_sha]);
        let h_foreign = run_git(&work, &["rev-parse", "HEAD"]);
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_foreign).await,
            PatchIdCarryoverCheck::Skip("merge_parent_not_from_base")
        );

        // 6. Force-pushed / non-ancestor rewrite -> MUST skip ("old_head_not_ancestor").
        run_git(&work, &["checkout", "-b", "branch-rebased", "main"]);
        let cur_main = std::fs::read_to_string(work.join("src/lib.rs")).unwrap();
        std::fs::write(
            work.join("src/lib.rs"),
            cur_main.replace(
                "pub fn line_25() -> i32 { 25 }",
                "pub fn line_25() -> i32 { 250 }",
            ),
        )
        .unwrap();
        run_git(&work, &["add", "src/lib.rs"]);
        run_git(&work, &["commit", "-m", "rebased commit"]);
        let h_rebased = run_git(&work, &["rev-parse", "HEAD"]);
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_rebased).await,
            PatchIdCarryoverCheck::Skip("old_head_not_ancestor")
        );

        // 7. Empty diff (PR's change already landed on main) -> MUST skip.
        run_git(&work, &["checkout", "main"]);
        let main_with_pr = std::fs::read_to_string(work.join("src/lib.rs"))
            .unwrap()
            .replace(
                "pub fn line_25() -> i32 { 25 }",
                "pub fn line_25() -> i32 { 250 }",
            );
        std::fs::write(work.join("src/lib.rs"), main_with_pr).unwrap();
        run_git(&work, &["add", "src/lib.rs"]);
        run_git(&work, &["commit", "-m", "main: land same change"]);
        run_git(&work, &["push", "origin", "main"]);

        run_git(&work, &["checkout", "-b", "branch-empty", &h3]);
        run_git(&work, &["merge", "--no-edit", "origin/main"]);
        let h_empty = run_git(&work, &["rev-parse", "HEAD"]);
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_empty).await,
            PatchIdCarryoverCheck::Skip("empty_or_invalid_patch_id_new")
        );
    }

    #[test]
    fn format_git_alternate_object_directories_quotes_special_chars_and_preserves_existing() {
        let sep = if cfg!(windows) { ';' } else { ':' };
        assert_eq!(
            format_git_alternate_object_directories("/repo/.git/objects", None),
            "/repo/.git/objects"
        );
        assert_eq!(
            format_git_alternate_object_directories("/repo/.git/objects", Some("")),
            "/repo/.git/objects"
        );
        assert_eq!(
            format_git_alternate_object_directories("/repo/.git/objects", Some("/alt/objects")),
            format!("/repo/.git/objects{sep}/alt/objects")
        );
        let special = format!("/tmp/dir{sep}with\"quote\\slash/objects");
        assert_eq!(
            format_git_alternate_object_directories(&special, Some("/alt/objects")),
            format!("\"/tmp/dir{sep}with\\\"quote\\\\slash/objects\"{sep}/alt/objects")
        );
    }

    #[tokio::test]
    async fn verify_clean_rebase_patch_id_rejects_whitespace_and_indentation_edits_in_merge_commits()
     {
        fn count_files(root: &Path) -> usize {
            let mut count = 0;
            let mut stack = vec![root.to_path_buf()];
            while let Some(dir) = stack.pop() {
                for entry in std::fs::read_dir(dir).unwrap() {
                    let path = entry.unwrap().path();
                    if path.is_dir() {
                        stack.push(path);
                    } else {
                        count += 1;
                    }
                }
            }
            count
        }

        let dir = tempfile::tempdir().unwrap();
        let (work, run_git) = init_patch_id_test_repo(dir.path());

        // Seed Python, YAML, and string-literal files on main.
        std::fs::write(
            work.join("app.py"),
            "def authorize(is_admin):\n    if not is_admin:\n        return False\n    return False\n",
        )
        .unwrap();
        std::fs::write(
            work.join("config.yaml"),
            "auth:\n  enabled: true\n  roles:\n    - viewer\n",
        )
        .unwrap();
        std::fs::write(work.join("query.txt"), "SELECT id FROM users\n").unwrap();
        run_git(&work, &["add", "app.py", "config.yaml", "query.txt"]);
        run_git(
            &work,
            &["commit", "-m", "main: add python, yaml, and query"],
        );
        run_git(&work, &["push", "origin", "main"]);

        // Create PR branch -> H1.
        run_git(&work, &["checkout", "-b", "task/ws-1", "main"]);
        let pr_py = "def authorize(is_admin):\n    if not is_admin:\n        return False\n    return True\n";
        let pr_yaml = "auth:\n  enabled: true\n  roles:\n    - viewer\n    - editor\n";
        let pr_query = "SELECT id, name FROM users\n";
        std::fs::write(work.join("app.py"), pr_py).unwrap();
        std::fs::write(work.join("config.yaml"), pr_yaml).unwrap();
        std::fs::write(work.join("query.txt"), pr_query).unwrap();
        run_git(&work, &["add", "app.py", "config.yaml", "query.txt"]);
        run_git(
            &work,
            &["commit", "-m", "feat: update authorize, roles, and query"],
        );
        let h1 = run_git(&work, &["rev-parse", "HEAD"]);
        run_git(&work, &["push", "-u", "origin", "task/ws-1"]);

        // Advance origin/main cleanly on an unrelated file.
        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("src/other.rs"), "pub fn other() -> i32 { 1 }\n").unwrap();
        run_git(&work, &["add", "src/other.rs"]);
        run_git(&work, &["commit", "-m", "main: update other"]);
        run_git(&work, &["push", "origin", "main"]);
        let base_tip_1 = run_git(&work, &["rev-parse", "refs/remotes/origin/main"]);

        // Genuine clean merge -> MUST return Equivalent.
        run_git(&work, &["checkout", "-b", "branch-clean", &h1]);
        run_git(&work, &["merge", "--no-edit", "origin/main"]);
        let h_clean = run_git(&work, &["rev-parse", "HEAD"]);
        let m_clean = match verify_clean_rebase_patch_id(&work, "main", &h1, &h_clean).await {
            PatchIdCarryoverCheck::Equivalent(m) => m,
            other => panic!("expected Equivalent for genuine clean merge, got {other:?}"),
        };
        assert_eq!(m_clean.merge_commits, 1);

        let base1 = git_unique_merge_base(&work, &base_tip_1, &h1)
            .await
            .unwrap();
        let pid_h1 = compute_git_patch_id(&work, &base1, &h1).await.unwrap();

        // 1. Python indentation change inside merge commit (moves `return True` inside `if`) ->
        //    collides under `git patch-id --stable`, MUST Skip("merge_tree_mismatch"), and must
        //    not write any loose objects into `.git/objects`.
        run_git(&work, &["checkout", "-b", "branch-py-indent", &h1]);
        run_git(&work, &["merge", "--no-commit", "--no-ff", "origin/main"]);
        std::fs::write(
            work.join("app.py"),
            "def authorize(is_admin):\n    if not is_admin:\n        return False\n        return True\n",
        )
        .unwrap();
        run_git(&work, &["add", "app.py"]);
        run_git(
            &work,
            &["commit", "-m", "merge origin/main with python indent edit"],
        );
        let h_py_indent = run_git(&work, &["rev-parse", "HEAD"]);
        let base_py = git_unique_merge_base(&work, &base_tip_1, &h_py_indent)
            .await
            .unwrap();
        assert_eq!(
            compute_git_patch_id(&work, &base_py, &h_py_indent).await,
            Some(pid_h1.clone()),
            "regression guard: git patch-id --stable strips indentation"
        );
        let objects_dir = work.join(".git/objects");
        let objects_before = count_files(&objects_dir);
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_py_indent).await,
            PatchIdCarryoverCheck::Skip("merge_tree_mismatch")
        );
        assert_eq!(
            count_files(&objects_dir),
            objects_before,
            "verify_clean_rebase_patch_id must stay read-only on .git/objects"
        );

        // 2. YAML indentation change inside merge commit -> collides under patch-id, MUST Skip.
        run_git(&work, &["checkout", "-b", "branch-yaml-indent", &h1]);
        run_git(&work, &["merge", "--no-commit", "--no-ff", "origin/main"]);
        std::fs::write(
            work.join("config.yaml"),
            "auth:\n  enabled: true\n  roles:\n    - viewer\n  - editor\n",
        )
        .unwrap();
        run_git(&work, &["add", "config.yaml"]);
        run_git(
            &work,
            &["commit", "-m", "merge origin/main with yaml indent edit"],
        );
        let h_yaml_indent = run_git(&work, &["rev-parse", "HEAD"]);
        let base_yaml = git_unique_merge_base(&work, &base_tip_1, &h_yaml_indent)
            .await
            .unwrap();
        assert_eq!(
            compute_git_patch_id(&work, &base_yaml, &h_yaml_indent).await,
            Some(pid_h1.clone()),
            "regression guard: git patch-id --stable strips YAML indentation"
        );
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_yaml_indent).await,
            PatchIdCarryoverCheck::Skip("merge_tree_mismatch")
        );

        // 3. String-literal whitespace edit inside merge commit -> collides under patch-id, MUST Skip.
        run_git(&work, &["checkout", "-b", "branch-str-ws", &h1]);
        run_git(&work, &["merge", "--no-commit", "--no-ff", "origin/main"]);
        std::fs::write(work.join("query.txt"), "SELECT  id,  name  FROM  users\n").unwrap();
        run_git(&work, &["add", "query.txt"]);
        run_git(
            &work,
            &[
                "commit",
                "-m",
                "merge origin/main with string whitespace edit",
            ],
        );
        let h_str_ws = run_git(&work, &["rev-parse", "HEAD"]);
        let base_str = git_unique_merge_base(&work, &base_tip_1, &h_str_ws)
            .await
            .unwrap();
        assert_eq!(
            compute_git_patch_id(&work, &base_str, &h_str_ws).await,
            Some(pid_h1.clone()),
            "regression guard: git patch-id --stable strips string whitespace"
        );
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_str_ws).await,
            PatchIdCarryoverCheck::Skip("merge_tree_mismatch")
        );

        // 4. Subsequent clean merge on top of an earlier whitespace-edited merge -> MUST still Skip.
        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("src/other.rs"), "pub fn other() -> i32 { 2 }\n").unwrap();
        run_git(&work, &["add", "src/other.rs"]);
        run_git(&work, &["commit", "-m", "main: update other again"]);
        run_git(&work, &["push", "origin", "main"]);

        run_git(&work, &["checkout", "-b", "branch-after-ws", &h_str_ws]);
        run_git(&work, &["merge", "--no-edit", "origin/main"]);
        let h_after_ws = run_git(&work, &["rev-parse", "HEAD"]);
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_after_ws).await,
            PatchIdCarryoverCheck::Skip("merge_tree_mismatch")
        );

        // 5. Conflicting whitespace merge resolved back to H1 (collides under `git patch-id --stable`)
        //    -> MUST Skip("merge_tree_conflict").
        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("query.txt"), "SELECT   id   FROM   users\n").unwrap();
        run_git(&work, &["add", "query.txt"]);
        run_git(&work, &["commit", "-m", "main: whitespace tweak on query"]);
        run_git(&work, &["push", "origin", "main"]);
        let base_tip_conflict = run_git(&work, &["rev-parse", "refs/remotes/origin/main"]);

        run_git(&work, &["checkout", "-b", "branch-ws-conflict", &h1]);
        let ws_conflict_out = std::process::Command::new("git")
            .current_dir(&work)
            .args(["merge", "--no-edit", "origin/main"])
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("git ws conflict merge");
        assert!(
            !ws_conflict_out.status.success(),
            "expected merge conflict on query.txt whitespace"
        );
        std::fs::write(work.join("query.txt"), pr_query).unwrap();
        run_git(&work, &["add", "query.txt"]);
        run_git(&work, &["commit", "-m", "resolve whitespace conflict"]);
        let h_ws_conflict = run_git(&work, &["rev-parse", "HEAD"]);
        let base_conflict = git_unique_merge_base(&work, &base_tip_conflict, &h_ws_conflict)
            .await
            .unwrap();
        assert_eq!(
            compute_git_patch_id(&work, &base_conflict, &h_ws_conflict).await,
            Some(pid_h1),
            "regression guard: resolved whitespace conflict still collides under git patch-id --stable"
        );
        assert_eq!(
            verify_clean_rebase_patch_id(&work, "main", &h1, &h_ws_conflict).await,
            PatchIdCarryoverCheck::Skip("merge_tree_conflict")
        );

        // 6. Linked git worktree: clean merge returns Equivalent, indentation edit returns Skip.
        let wt = dir.path().join("linked-worktree");
        run_git(
            &work,
            &[
                "worktree",
                "add",
                "--detach",
                wt.to_str().unwrap(),
                &h_clean,
            ],
        );
        match verify_clean_rebase_patch_id(&wt, "main", &h1, &h_clean).await {
            PatchIdCarryoverCheck::Equivalent(m) => assert_eq!(m.new_head, h_clean),
            other => panic!("expected Equivalent from linked worktree, got {other:?}"),
        }
        assert_eq!(
            verify_clean_rebase_patch_id(&wt, "main", &h1, &h_py_indent).await,
            PatchIdCarryoverCheck::Skip("merge_tree_mismatch")
        );

        // 7. End-to-end evaluate_patch_id_review_carryover rejects the Python indentation edit.
        let dispatch: AgentId = "dispatch:mac-pro".parse().unwrap();
        let judge_agent: AgentId = "antigravity:judge-ws".parse().unwrap();
        let repos = vec!["github.com/o/r".to_owned()];
        let pr_url = "https://github.com/o/r/pull/99";
        let pr = PullRequest {
            url: pr_url.to_owned(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/ws-1".to_owned(),
            head_oid: h_py_indent.clone(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: vec!["rust".to_owned()],
            billing_refused_checks: Vec::new(),
        };
        let review_run = board_proto::Run {
            id: "run-prevrev-ws".parse().unwrap(),
            task_id: Some("factory-99".parse().unwrap()),
            board: Some("factory".parse().unwrap()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: Some(judge_agent.clone()),
            state: RunState::Succeeded,
            created_at: "2026-12-25T10:00:00Z".parse().unwrap(),
            started_at: Some("2026-12-25T10:00:01Z".parse().unwrap()),
            ended_at: Some("2026-12-25T10:02:00Z".parse().unwrap()),
            updated_at: "2026-12-25T10:02:00Z".parse().unwrap(),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("review".to_owned()),
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            cost_units: 2,
            policy_version: None,
            conflict_locks: Vec::new(),
            outcome: None,
            reason: None,
        };
        let pass_note = note(
            2,
            judge_agent.as_str(),
            NoteKind::Decision,
            &format!(
                "decision: review: pass. Verified logic.\n\
                 pr: {pr_url}\n\
                 headRefOid: {h1}"
            ),
            "2026-12-25T10:02:00Z",
        );
        let mut d = detail(vec![pass_note], serde_json::json!([]));
        d.task.id = "factory-99".parse().unwrap();
        d.task.status = TaskStatus::Review;
        d.task.owner = Some("antigravity:worker".parse().unwrap());
        assert_eq!(
            evaluate_patch_id_review_carryover(
                &d,
                std::slice::from_ref(&review_run),
                &repos,
                Some(&pr),
                &work,
                &dispatch,
            )
            .await,
            PatchIdCarryoverDecision::Skip("merge_tree_mismatch")
        );
    }

    #[tokio::test]
    async fn evaluate_patch_id_review_carryover_preserves_after_merge_and_rejects_invalid_history()
    {
        let dir = tempfile::tempdir().unwrap();
        let (work, run_git) = init_patch_id_test_repo(dir.path());

        run_git(&work, &["checkout", "-b", "task/factory-7", "main"]);
        let orig = std::fs::read_to_string(work.join("src/lib.rs")).unwrap();
        std::fs::write(
            work.join("src/lib.rs"),
            orig.replace(
                "pub fn line_20() -> i32 { 20 }",
                "pub fn line_20() -> i32 { 200 }",
            ),
        )
        .unwrap();
        run_git(&work, &["add", "src/lib.rs"]);
        run_git(&work, &["commit", "-m", "feat: update line_20"]);
        let h1 = run_git(&work, &["rev-parse", "HEAD"]);

        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("src/other.rs"), "pub fn other() -> i32 { 9 }\n").unwrap();
        run_git(&work, &["add", "src/other.rs"]);
        run_git(&work, &["commit", "-m", "main: bump other"]);
        run_git(&work, &["push", "origin", "main"]);

        run_git(&work, &["checkout", "task/factory-7"]);
        run_git(&work, &["merge", "--no-edit", "origin/main"]);
        let h2 = run_git(&work, &["rev-parse", "HEAD"]);

        let dispatch: AgentId = "dispatch:mac-pro".parse().unwrap();
        let repos = vec!["github.com/o/r".to_owned()];
        let pr_url = "https://github.com/o/r/pull/42";
        let pr = PullRequest {
            url: pr_url.to_owned(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/factory-7".to_owned(),
            head_oid: h2.clone(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: vec!["rust".to_owned(), "web".to_owned()],
            billing_refused_checks: Vec::new(),
        };

        let judge_agent: AgentId = "antigravity:judge-1".parse().unwrap();
        let review_run = board_proto::Run {
            id: "run-prevrev1".parse().unwrap(),
            task_id: Some("factory-7".parse().unwrap()),
            board: Some("factory".parse().unwrap()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: Some(judge_agent.clone()),
            state: RunState::Succeeded,
            created_at: "2026-12-25T10:00:00Z".parse().unwrap(),
            started_at: Some("2026-12-25T10:00:01Z".parse().unwrap()),
            ended_at: Some("2026-12-25T10:02:00Z".parse().unwrap()),
            updated_at: "2026-12-25T10:02:00Z".parse().unwrap(),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("review".to_owned()),
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            cost_units: 2,
            policy_version: None,
            conflict_locks: Vec::new(),
            outcome: None,
            reason: None,
        };

        let pass_note = note(
            2,
            judge_agent.as_str(),
            NoteKind::Decision,
            &format!(
                "decision: review: pass. Verified logic.\n\
                 pr: {pr_url}\n\
                 headRefOid: {h1}\n\
                 check: cargo test --workspace => 0\n\
                 after merge: deploy/upgrade.sh --yes"
            ),
            "2026-12-25T10:02:00Z",
        );
        let disp_finding = note(
            3,
            "dispatch:mac-pro",
            NoteKind::Finding,
            &format!(
                "finding: the checks rust of {pr_url} failed at commit {}.",
                &h1[..12]
            ),
            "2026-12-25T10:05:00Z",
        );
        let disp_void = note(
            4,
            "dispatch:mac-pro",
            NoteKind::Decision,
            "decision: review: void. The dispatcher set this task open for a new worker: checks failed.",
            "2026-12-25T10:35:00Z",
        );

        let mut d = detail(
            vec![pass_note.clone(), disp_finding.clone(), disp_void.clone()],
            serde_json::json!([]),
        );
        d.task.status = TaskStatus::Review;
        d.task.owner = Some("claude:worker".parse().unwrap());

        // 1. Valid clean base merge after dispatcher void -> CarryForward preserving after merge!
        let ev = match evaluate_patch_id_review_carryover(
            &d,
            std::slice::from_ref(&review_run),
            &repos,
            Some(&pr),
            &work,
            &dispatch,
        )
        .await
        {
            PatchIdCarryoverDecision::CarryForward(ev) => ev,
            other => panic!("expected CarryForward, got {other:?}"),
        };
        assert_eq!(ev.old_head, h1);
        assert_eq!(ev.new_head, h2);
        assert_eq!(ev.prior_pass_note_id, 2);
        assert_eq!(ev.after_merge, vec!["deploy/upgrade.sh --yes".to_owned()]);

        let run_id: RunId = "run-carry01".parse().unwrap();
        let note_text = patch_id_review_carryover_note(&ev, Some(&run_id));
        assert_eq!(review_verdict(&note_text), Some(ReviewVerdict::Pass));
        assert!(note_text.contains(PATCH_ID_CARRYOVER_MARKER), "{note_text}");
        assert!(note_text.contains(&h1), "{note_text}");
        assert!(note_text.contains(&h2), "{note_text}");
        assert!(note_text.contains(&ev.patch_id), "{note_text}");
        assert_eq!(
            after_merge_checks(&note_text),
            vec!["deploy/upgrade.sh --yes".to_owned()]
        );
        let carried_note = note(
            5,
            dispatch.as_str(),
            NoteKind::Decision,
            &note_text,
            "2026-12-25T10:40:00Z",
        );
        assert_eq!(passed_head(&carried_note).as_deref(), Some(h2.as_str()));
        assert_eq!(
            passed_pr(&d, &carried_note, &repos),
            PassedPr::Url(pr_url.to_owned())
        );

        // 2. Pending CI on H2 must NOT carry forward.
        let mut pr_pending = pr.clone();
        pr_pending.checks = Checks::Pending;
        assert_eq!(
            evaluate_patch_id_review_carryover(
                &d,
                std::slice::from_ref(&review_run),
                &repos,
                Some(&pr_pending),
                &work,
                &dispatch,
            )
            .await,
            PatchIdCarryoverDecision::Skip("checks_not_passed")
        );

        // 3. Unauthorized prior pass (no managed run / legacy judge note) must skip.
        assert_eq!(
            evaluate_patch_id_review_carryover(&d, &[], &repos, Some(&pr), &work, &dispatch).await,
            PatchIdCarryoverDecision::Skip("unauthorized_prior_pass")
        );

        // 4. Subsequent review: fail must skip.
        let mut d_fail = d.clone();
        d_fail.notes.push(note(
            6,
            judge_agent.as_str(),
            NoteKind::Decision,
            "decision: review: fail. Regression found.",
            "2026-12-25T10:36:00Z",
        ));
        assert_eq!(
            evaluate_patch_id_review_carryover(
                &d_fail,
                std::slice::from_ref(&review_run),
                &repos,
                Some(&pr),
                &work,
                &dispatch,
            )
            .await,
            PatchIdCarryoverDecision::Skip("prior_review_fail_after_pass")
        );

        // 5. Human-ask reopen must skip.
        let mut d_ask = detail(
            vec![
                pass_note.clone(),
                note(
                    7,
                    "dispatch:mac-pro",
                    NoteKind::Decision,
                    "decision: review: void. The user answered ask #9 from dispatch:mac-pro: Please rework. Setting task open for a new worker.",
                    "2026-12-25T10:36:00Z",
                ),
            ],
            serde_json::json!([]),
        );
        d_ask.task.status = TaskStatus::Review;
        d_ask.task.owner = Some("claude:worker".parse().unwrap());
        assert_eq!(
            evaluate_patch_id_review_carryover(
                &d_ask,
                std::slice::from_ref(&review_run),
                &repos,
                Some(&pr),
                &work,
                &dispatch,
            )
            .await,
            PatchIdCarryoverDecision::Skip("reopened_by_human_ask")
        );

        // 6. Non-dispatcher finding after prior pass must skip.
        let mut d_finding = d.clone();
        d_finding.notes.push(note(
            8,
            "t3:human-rev",
            NoteKind::Finding,
            "finding: subtle race condition",
            "2026-12-25T10:36:00Z",
        ));
        assert_eq!(
            evaluate_patch_id_review_carryover(
                &d_finding,
                std::slice::from_ref(&review_run),
                &repos,
                Some(&pr),
                &work,
                &dispatch,
            )
            .await,
            PatchIdCarryoverDecision::Skip("finding_after_prior_pass")
        );
    }

    #[tokio::test]
    async fn advance_pr_defers_billing_refusal_past_hold_cap_without_voiding_pass() {
        use board_proto::{AgentRole, CreateBoard, CreateTask, Priority, RegisterAgent, Runtime};
        use board_server::{AppState, Db, ManualClock, ServerConfig};
        use tokio::net::TcpListener;

        struct PanicGh;
        impl Gh for PanicGh {
            fn view<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
            ) -> BoxFuture<'a, Result<PullRequest>> {
                panic!("view should not be called")
            }
            fn ready<'a>(&'a self, _project: &'a Path, _pr: &'a str) -> BoxFuture<'a, Result<()>> {
                panic!("ready should not be called")
            }
            fn update_branch<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
            ) -> BoxFuture<'a, Result<Updated>> {
                panic!("update_branch should not be called")
            }
            fn merge<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
                _head: &'a str,
            ) -> BoxFuture<'a, Result<MergeSubmit>> {
                panic!("merge should not be called")
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("server.db");
        let db = Db::open(&db_path).unwrap();
        let t0: Timestamp = "2026-12-25T12:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(t0));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock);
        let dev: DeviceName = "mac-billing".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let dispatch_id: AgentId = format!("dispatch:{dev}").parse().unwrap();
        let worker_id: AgentId = "claude:worker-b".parse().unwrap();
        let dispatch_client =
            Client::new(&base_url, token.clone(), Some(dispatch_id.clone()), None).unwrap();
        let worker_client =
            Client::new(&base_url, token.clone(), Some(worker_id.clone()), None).unwrap();
        for (c, id, role) in [
            (&dispatch_client, &dispatch_id, AgentRole::Coordinator),
            (&worker_client, &worker_id, AgentRole::Worker),
        ] {
            c.register(&RegisterAgent {
                id: id.clone(),
                device: dev.clone(),
                runtime: Runtime::Antigravity,
                role,
                repo: Some("github.com/o/r".into()),
                branch: None,
                cwd: None,
                title: None,
                forked_from: None,
                native_ids: BTreeMap::new(),

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        dispatch_client
            .create_board(&CreateBoard {
                slug: "vps".parse().unwrap(),
                title: "VPS".into(),
                goal: String::new(),
                repos: vec!["github.com/o/r".into()],
                autopilot: true,
                home_devices: vec![dev.clone()],
                temporary: false,
            })
            .await
            .unwrap();

        let created = worker_client
            .create_task(&CreateTask {
                agent: worker_id.clone(),
                board: "vps".parse().unwrap(),
                title: "Passed PR hit by billing refusal".into(),
                body: String::new(),
                acceptance: String::new(),
                priority: Priority::P2,
                parent: None,
                blockers: vec![],
                auto: Some(true),
                claim: true,
                not_before: None,
                rank: None,
                rank_top: false,
                repo: Some("github.com/o/r".into()),
                weight: None,
                resource_units: None,
                requires: vec![],
                tolerations: vec![],
                conflict_keys: vec![],
                affinity: None,
                preferred_runner: None,
                origin: None,
                size: None,
                before: None,
                after: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
            })
            .await
            .unwrap();
        worker_client
            .update_task(
                &created.id,
                &UpdateTask {
                    agent: Some(worker_id.clone().into()),
                    version: created.version,
                    status: Some(TaskStatus::Review),
                    reason: None,
                    title: None,
                    body: None,
                    acceptance: None,
                    priority: None,
                    blockers: None,
                    blocked_reason: None,
                    auto: None,
                    not_before: None,
                    rank: None,
                    owner: None,
                    repo: None,
                    weight: None,
                    resource_units: None,
                    requires: None,
                    tolerations: None,
                    conflict_keys: None,
                    affinity: None,
                    preferred_runner: None,
                    size: None,
                    cooled: None,
                    before: None,
                    after: None,
                    expedited: None,
                    wait_for_device: None,
                    proposal: None,
                    parent: None,
                },
            )
            .await
            .unwrap();

        let url = "https://github.com/o/r/pull/484";
        let head = "111122223333444455556666777788889999aaaa";
        let mut merges = BTreeMap::new();
        let mut merge = Merge::new(t0);

        let billing_failed_pr = || PullRequest {
            url: url.to_owned(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/vps-1".to_owned(),
            head_oid: head.to_owned(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Waits,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Failed(vec!["validate".into()]),
            passed_checks: Vec::new(),
            billing_refused_checks: vec!["validate".into()],
        };

        // 1. Pure billing-refused Checks::Failed across 0m, 30m, 60m -> NEVER voids!
        for dt in [TimeDelta::zero(), PR_HOLD_WAIT, PR_HOLD_WAIT * 2] {
            let d = dispatch_client.task(&created.id).await.unwrap();
            let outcome = advance_pr(
                &dispatch_id,
                &dispatch_client,
                &PanicGh,
                Path::new("."),
                &d,
                url,
                billing_failed_pr(),
                &mut merges,
                &mut merge,
                t0 + dt,
            )
            .await
            .unwrap();
            assert!(
                matches!(
                    outcome,
                    AdvanceOutcome::Deferred { ref reason, .. }
                        if reason.contains("billing refusal") && reason.contains("validate")
                ),
                "expected billing-refusal Deferred at +{dt:?}, got {outcome:?}"
            );
            assert!(merge.hold.is_none(), "billing refusal must not charge hold");
        }
        let d_after_failed = dispatch_client.task(&created.id).await.unwrap();
        assert_eq!(d_after_failed.task.status, TaskStatus::Review);
        assert!(
            !d_after_failed
                .notes
                .iter()
                .any(|n| decision_review_verdict(n) == Some(ReviewVerdict::Void)),
            "billing refusal must never void review: pass"
        );
        let hold_notes: Vec<_> = d_after_failed
            .notes
            .iter()
            .filter(|n| n.text.starts_with(BILLING_REFUSAL_HOLD_NOTE_PREFIX))
            .collect();
        assert_eq!(
            hold_notes.len(),
            1,
            "Trail Rule billing-refusal hold note must be deduplicated: {hold_notes:?}"
        );
        assert!(hold_notes[0].text.contains("[checks_refused]"));
        assert!(hold_notes[0].text.contains("validate"));

        // 2. Fallback CI passed, but GitHub still holds MergeState::Waits due to required
        //    billing-refused Actions check -> also defers cleanly past PR_HOLD_WAIT!
        let billing_waits_pr = || PullRequest {
            checks: Checks::Passed,
            passed_checks: vec!["ci/circleci: validate".into()],
            ..billing_failed_pr()
        };
        for dt in [PR_HOLD_WAIT * 3, PR_HOLD_WAIT * 4] {
            let d = dispatch_client.task(&created.id).await.unwrap();
            let outcome = advance_pr(
                &dispatch_id,
                &dispatch_client,
                &PanicGh,
                Path::new("."),
                &d,
                url,
                billing_waits_pr(),
                &mut merges,
                &mut merge,
                t0 + dt,
            )
            .await
            .unwrap();
            assert!(
                matches!(
                    outcome,
                    AdvanceOutcome::Deferred { ref reason, .. }
                        if reason.contains("billing-refused") && reason.contains("validate")
                ),
                "expected billing MergeWaits Deferred, got {outcome:?}"
            );
            assert!(merge.hold.is_none());
        }
        let d_after_waits = dispatch_client.task(&created.id).await.unwrap();
        assert_eq!(d_after_waits.task.status, TaskStatus::Review);
        assert_eq!(
            d_after_waits
                .notes
                .iter()
                .filter(|n| {
                    n.text.starts_with(BILLING_REFUSAL_HOLD_NOTE_PREFIX)
                        && n.text.contains("[merge_held]")
                })
                .count(),
            1
        );

        // 3. Real non-billing failure (`billing_refused_checks` empty) STILL voids after
        //    PR_HOLD_WAIT.
        let real_failed_pr = || PullRequest {
            checks: Checks::Failed(vec!["rust-test".into()]),
            billing_refused_checks: Vec::new(),
            ..billing_failed_pr()
        };
        let t_real = t0 + PR_HOLD_WAIT * 5;
        let d = dispatch_client.task(&created.id).await.unwrap();
        let o1 = advance_pr(
            &dispatch_id,
            &dispatch_client,
            &PanicGh,
            Path::new("."),
            &d,
            url,
            real_failed_pr(),
            &mut merges,
            &mut merge,
            t_real,
        )
        .await
        .unwrap();
        assert!(matches!(o1, AdvanceOutcome::Deferred { .. }));
        let d = dispatch_client.task(&created.id).await.unwrap();
        let o2 = advance_pr(
            &dispatch_id,
            &dispatch_client,
            &PanicGh,
            Path::new("."),
            &d,
            url,
            real_failed_pr(),
            &mut merges,
            &mut merge,
            t_real + PR_HOLD_WAIT,
        )
        .await
        .unwrap();
        assert!(matches!(o2, AdvanceOutcome::Reopened(_)));
        let d_reopened = dispatch_client.task(&created.id).await.unwrap();
        assert_eq!(d_reopened.task.status, TaskStatus::Open);
        assert!(
            d_reopened
                .notes
                .iter()
                .any(|n| decision_review_verdict(n) == Some(ReviewVerdict::Void))
        );

        state.shutdown();
        server_handle.abort();
    }

    #[tokio::test]
    async fn check_shared_pr_merge_gate_accepts_clean_base_merge_patch_id_and_holds_on_code_change()
    {
        use board_proto::{
            AgentRole, CreateBoard, CreateRun, CreateTask, Priority, RegisterAgent, Runtime,
        };
        use board_server::{AppState, Db, ManualClock, ServerConfig};
        use tokio::net::TcpListener;

        let dir = tempfile::tempdir().unwrap();
        let (work, run_git) = init_patch_id_test_repo(dir.path());

        // PR branch with H1 -> clean origin/main merge H2 -> code-edit commit H3.
        run_git(&work, &["checkout", "-b", "task/shared", "main"]);
        let orig = std::fs::read_to_string(work.join("src/lib.rs")).unwrap();
        std::fs::write(
            work.join("src/lib.rs"),
            orig.replace(
                "pub fn line_10() -> i32 { 10 }",
                "pub fn line_10() -> i32 { 100 }",
            ),
        )
        .unwrap();
        run_git(&work, &["add", "src/lib.rs"]);
        run_git(&work, &["commit", "-m", "feat: shared PR"]);
        let h1 = run_git(&work, &["rev-parse", "HEAD"]);

        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("src/other.rs"), "pub fn other() -> i32 { 7 }\n").unwrap();
        run_git(&work, &["add", "src/other.rs"]);
        run_git(&work, &["commit", "-m", "main: unrelated"]);
        run_git(&work, &["push", "origin", "main"]);

        run_git(&work, &["checkout", "task/shared"]);
        run_git(&work, &["merge", "--no-edit", "origin/main"]);
        let h2 = run_git(&work, &["rev-parse", "HEAD"]);

        std::fs::write(work.join("src/extra.rs"), "pub fn changed() {}\n").unwrap();
        run_git(&work, &["add", "src/extra.rs"]);
        run_git(&work, &["commit", "-m", "feat: extra code"]);
        let h3 = run_git(&work, &["rev-parse", "HEAD"]);

        let db_path = dir.path().join("server.db");
        let db = Db::open(&db_path).unwrap();
        let t0: Timestamp = "2026-12-25T13:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(t0));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock);
        let dev: DeviceName = "mac-shared".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let dispatch_id: AgentId = format!("dispatch:{dev}").parse().unwrap();
        let worker_id: AgentId = "claude:worker-s".parse().unwrap();
        let judge_id: AgentId = "antigravity:judge-s".parse().unwrap();
        let dispatch_client =
            Client::new(&base_url, token.clone(), Some(dispatch_id.clone()), None).unwrap();
        let worker_client =
            Client::new(&base_url, token.clone(), Some(worker_id.clone()), None).unwrap();
        let judge_client =
            Client::new(&base_url, token.clone(), Some(judge_id.clone()), None).unwrap();

        for (c, id, role) in [
            (&dispatch_client, &dispatch_id, AgentRole::Coordinator),
            (&worker_client, &worker_id, AgentRole::Worker),
            (&judge_client, &judge_id, AgentRole::Worker),
        ] {
            c.register(&RegisterAgent {
                id: id.clone(),
                device: dev.clone(),
                runtime: Runtime::Antigravity,
                role,
                repo: Some("github.com/o/r".into()),
                branch: None,
                cwd: None,
                title: None,
                forked_from: None,
                native_ids: BTreeMap::new(),

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        worker_client
            .set_state(
                &worker_id,
                &board_proto::AgentStateUpdate {
                    state: AgentState::Idle,
                    paused_until: None,
                    said: None,
                    token_usage: None,
                    stop: None,
                },
            )
            .await
            .unwrap();

        let board = dispatch_client
            .create_board(&CreateBoard {
                slug: "factory".parse().unwrap(),
                title: "Factory".into(),
                goal: String::new(),
                repos: vec!["github.com/o/r".into()],
                autopilot: true,
                home_devices: vec![dev.clone()],
                temporary: false,
            })
            .await
            .unwrap();

        let pr_url = "https://github.com/o/r/pull/90";
        let make_passed_task = |title: &str, head: &str| {
            let worker_client = worker_client.clone();
            let dispatch_client = dispatch_client.clone();
            let judge_client = judge_client.clone();
            let worker_id = worker_id.clone();
            let judge_id = judge_id.clone();
            let dev = dev.clone();
            let title = title.to_owned();
            let head = head.to_owned();
            async move {
                let created = worker_client
                    .create_task(&CreateTask {
                        agent: worker_id.clone(),
                        board: "factory".parse().unwrap(),
                        title,
                        body: String::new(),
                        acceptance: String::new(),
                        priority: Priority::P2,
                        parent: None,
                        blockers: vec![],
                        auto: Some(true),
                        claim: true,
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        repo: Some("github.com/o/r".into()),
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        origin: None,
                        size: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap();
                worker_client
                    .update_task(
                        &created.id,
                        &UpdateTask {
                            agent: Some(worker_id.clone().into()),
                            version: created.version,
                            status: Some(TaskStatus::Review),
                            reason: None,
                            title: None,
                            body: None,
                            acceptance: None,
                            priority: None,
                            blockers: None,
                            blocked_reason: None,
                            auto: None,
                            not_before: None,
                            rank: None,
                            owner: None,
                            repo: None,
                            weight: None,
                            resource_units: None,
                            requires: None,
                            tolerations: None,
                            conflict_keys: None,
                            affinity: None,
                            preferred_runner: None,
                            size: None,
                            cooled: None,
                            before: None,
                            after: None,
                            expedited: None,
                            wait_for_device: None,
                            proposal: None,
                            parent: None,
                        },
                    )
                    .await
                    .unwrap();
                let run = dispatch_client
                    .create_run(&CreateRun {
                        task_id: Some(created.id.clone()),
                        board: Some("factory".parse().unwrap()),
                        kind: RunKind::Review,
                        origin: RunOrigin::Managed,
                        device: dev,
                        runner: "acp".into(),
                        agent_id: Some(judge_id.clone()),
                        state: Some(RunState::Running),
                        lease_ttl_secs: Some(300),
                        lease_expires_at: None,
                        worktree_branch: None,
                        cwd: None,
                        title: Some("review".into()),
                        attach_hint: None,
                        cost_units: 2,
                        policy_version: None,
                        conflict_keys: vec![],
                    })
                    .await
                    .unwrap();
                let pass = judge_client
                    .add_note(
                        &created.id,
                        &AddNote {
                            agent: judge_id,
                            kind: NoteKind::Decision,
                            text: format!(
                                "decision: review: pass. OK.\npr: {pr_url}\nheadRefOid: {head}"
                            ),
                        },
                    )
                    .await
                    .unwrap();
                dispatch_client
                    .update_run(
                        &run.id,
                        &UpdateRun {
                            state: Some(RunState::Succeeded),
                            ..UpdateRun::default()
                        },
                    )
                    .await
                    .unwrap();
                (created.id, pass)
            }
        };

        let (t1, pass1) = make_passed_task("Task A on H1", &h1).await;
        let (_t2, _pass2) = make_passed_task("Task B on H2", &h2).await;

        let d1 = dispatch_client.task(&t1).await.unwrap();
        let pr_h2 = PullRequest {
            url: pr_url.to_owned(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/shared".to_owned(),
            head_oid: h2.clone(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: vec!["rust".into()],
            billing_refused_checks: Vec::new(),
        };

        // Task A passed on H1, Task B passed on H2 (clean origin/main merge) -> NO HOLD!
        let hold = check_shared_pr_merge_gate(
            &board,
            &dispatch_id,
            &dispatch_client,
            &d1,
            &pass1,
            pr_url,
            &pr_h2,
            Some(&work),
            &BTreeSet::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            hold,
            SharedPrGateOutcome::Clear,
            "shared PR merge gate must allow clean base merge with identical patch-id"
        );

        // Task C passed on H3 (extra non-merge commit) -> MUST NOT merge; since all
        // sharing tasks are in review and t1/t2 have stale passes relative to H3, the gate
        // voids t1 and t2 in place for re-review on H3!
        let (t3, _pass3) = make_passed_task("Task C on H3", &h3).await;
        let pr_h3 = PullRequest {
            head_oid: h3.clone(),
            ..pr_h2
        };
        let d1_refreshed = dispatch_client.task(&t1).await.unwrap();
        let hold_changed = check_shared_pr_merge_gate(
            &board,
            &dispatch_id,
            &dispatch_client,
            &d1_refreshed,
            &pass1,
            pr_url,
            &pr_h3,
            Some(&work),
            &BTreeSet::new(),
        )
        .await
        .unwrap();
        assert!(
            matches!(hold_changed, SharedPrGateOutcome::SelfReReviewRequested(_)),
            "shared PR merge gate must void stale pass on H1 for re-review when PR advanced to H3: {hold_changed:?}"
        );
        let d1_after = dispatch_client.task(&t1).await.unwrap();
        assert_eq!(d1_after.task.status, TaskStatus::Review);
        assert!(
            d1_after.notes.iter().any(is_rereview_void_note),
            "stale task t1 must receive in-place re-review void note: {:?}",
            d1_after.notes
        );
        let d3_after = dispatch_client.task(&t3).await.unwrap();
        assert!(
            !d3_after.notes.iter().any(is_rereview_void_note),
            "current-head task t3 must keep its standing review: pass: {:?}",
            d3_after.notes
        );

        state.shutdown();
        server_handle.abort();
    }

    #[tokio::test]
    async fn check_shared_pr_merge_gate_ignores_direct_and_transitive_blocked_yield_notes() {
        use board_proto::{
            AgentRole, CreateBoard, CreateRun, CreateTask, Priority, RegisterAgent, Runtime,
        };
        use board_server::{AppState, Db, ManualClock, ServerConfig};
        use tokio::net::TcpListener;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("server.db");
        let db = Db::open(&db_path).unwrap();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(t0));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock);
        let dev: DeviceName = "mac-gate".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let dispatch_id: AgentId = format!("dispatch:{dev}").parse().unwrap();
        let worker_id: AgentId = "antigravity:worker-g".parse().unwrap();
        let judge_id: AgentId = "antigravity:judge-g".parse().unwrap();
        let dispatch_client =
            Client::new(&base_url, token.clone(), Some(dispatch_id.clone()), None).unwrap();
        let worker_client =
            Client::new(&base_url, token.clone(), Some(worker_id.clone()), None).unwrap();
        let judge_client =
            Client::new(&base_url, token.clone(), Some(judge_id.clone()), None).unwrap();

        for (c, id, role) in [
            (&dispatch_client, &dispatch_id, AgentRole::Coordinator),
            (&worker_client, &worker_id, AgentRole::Worker),
            (&judge_client, &judge_id, AgentRole::Worker),
        ] {
            c.register(&RegisterAgent {
                id: id.clone(),
                device: dev.clone(),
                runtime: Runtime::Antigravity,
                role,
                repo: Some("github.com/o/r".into()),
                branch: None,
                cwd: None,
                title: None,
                forked_from: None,
                native_ids: BTreeMap::new(),
                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        worker_client
            .set_state(
                &worker_id,
                &board_proto::AgentStateUpdate {
                    state: AgentState::Idle,
                    paused_until: None,
                    said: None,
                    token_usage: None,
                    stop: None,
                },
            )
            .await
            .unwrap();

        let board = dispatch_client
            .create_board(&CreateBoard {
                slug: "factory".parse().unwrap(),
                title: "Factory".into(),
                goal: String::new(),
                repos: vec!["github.com/o/r".into()],
                autopilot: true,
                home_devices: vec![dev.clone()],
                temporary: false,
            })
            .await
            .unwrap();

        let pr_url = "https://github.com/o/r/pull/321";
        let head = "0e2ceedadc31888e2e839a699987eddaf6385dd6";

        let make_task = |title: &str, blockers: Vec<TaskId>, claim: bool| {
            let worker_client = worker_client.clone();
            let worker_id = worker_id.clone();
            let title = title.to_owned();
            async move {
                worker_client
                    .create_task(&CreateTask {
                        agent: worker_id,
                        board: "factory".parse().unwrap(),
                        title,
                        body: String::new(),
                        acceptance: String::new(),
                        priority: Priority::P2,
                        parent: None,
                        blockers,
                        auto: Some(true),
                        claim,
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        repo: Some("github.com/o/r".into()),
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        origin: None,
                        size: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap()
            }
        };

        let update_blank = |version: i64| UpdateTask {
            agent: Some(worker_id.clone().into()),
            version,
            status: None,
            reason: None,
            title: None,
            body: None,
            acceptance: None,
            priority: None,
            blockers: None,
            blocked_reason: None,
            auto: None,
            not_before: None,
            rank: None,
            owner: None,
            repo: None,
            weight: None,
            resource_units: None,
            requires: None,
            tolerations: None,
            conflict_keys: None,
            affinity: None,
            preferred_runner: None,
            size: None,
            cooled: None,
            before: None,
            after: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
            parent: None,
        };

        // Merging task A: in review with standing `review: pass` on PR #321.
        let task_a = make_task("Merging task A", vec![], true).await;
        worker_client
            .update_task(
                &task_a.id,
                &UpdateTask {
                    status: Some(TaskStatus::Review),
                    ..update_blank(task_a.version)
                },
            )
            .await
            .unwrap();
        let rev_run = dispatch_client
            .create_run(&CreateRun {
                task_id: Some(task_a.id.clone()),
                board: Some("factory".parse().unwrap()),
                kind: RunKind::Review,
                origin: RunOrigin::Managed,
                device: dev.clone(),
                runner: "acp".into(),
                agent_id: Some(judge_id.clone()),
                state: Some(RunState::Running),
                lease_ttl_secs: Some(300),
                lease_expires_at: None,
                worktree_branch: None,
                cwd: None,
                title: Some("review A".into()),
                attach_hint: None,
                cost_units: 2,
                policy_version: None,
                conflict_keys: vec![],
            })
            .await
            .unwrap();
        let pass_a = judge_client
            .add_note(
                &task_a.id,
                &AddNote {
                    agent: judge_id.clone(),
                    kind: NoteKind::Decision,
                    text: format!("decision: review: pass. OK.\npr: {pr_url}\nheadRefOid: {head}"),
                },
            )
            .await
            .unwrap();
        dispatch_client
            .update_run(
                &rev_run.id,
                &UpdateRun {
                    state: Some(RunState::Succeeded),
                    ..UpdateRun::default()
                },
            )
            .await
            .unwrap();

        // Task B: directly blocked on A, returned to open with yield note citing PR #321 + SHA.
        let task_b = make_task("Blocked yield task B", vec![], true).await;
        worker_client
            .add_note(
                &task_b.id,
                &AddNote {
                    agent: worker_id.clone(),
                    kind: NoteKind::Note,
                    text: format!(
                        "Yielding to {} (PR #321, {pr_url}, currently in review, head 0e2ceeda).",
                        task_a.id
                    ),
                },
            )
            .await
            .unwrap();
        worker_client
            .update_task(
                &task_b.id,
                &UpdateTask {
                    status: Some(TaskStatus::Open),
                    blockers: Some(vec![task_a.id.clone()]),
                    ..update_blank(task_b.version)
                },
            )
            .await
            .unwrap();
        dispatch_client
            .add_note(
                &task_b.id,
                &AddNote {
                    agent: dispatch_id.clone(),
                    kind: NoteKind::Note,
                    text: format!(
                        "removed empty worker worktree and deleted local branch task/{} (worker stopped without commits)",
                        task_b.id
                    ),
                },
            )
            .await
            .unwrap();

        // Intermediate task M: blocked on A, never mentions PR #321 or head SHA (so it is
        // absent from the candidate query results and exercises `is_blocked_on`'s fetch path).
        let task_mid = make_task("Intermediate blocker M", vec![task_a.id.clone()], false).await;

        // Task C: transitively blocked on A via M (`C -> M -> A`), even with an explicit `pr:`
        // line in its note — still must NOT deadlock A's merge.
        let task_c = make_task("Transitively blocked task C", vec![], true).await;
        worker_client
            .add_note(
                &task_c.id,
                &AddNote {
                    agent: worker_id.clone(),
                    kind: NoteKind::Note,
                    text: format!("Waiting on {} -> {}.\npr: {pr_url}", task_mid.id, task_a.id),
                },
            )
            .await
            .unwrap();
        worker_client
            .update_task(
                &task_c.id,
                &UpdateTask {
                    status: Some(TaskStatus::Open),
                    blockers: Some(vec![task_mid.id.clone()]),
                    ..update_blank(task_c.version)
                },
            )
            .await
            .unwrap();

        // Task D: NOT blocked on A, returned to open without commits citing PR #321 + SHA
        // (even before empty-worktree cleanup note is written).
        let task_d = make_task("Unblocked lease-yield task D", vec![], true).await;
        worker_client
            .add_note(
                &task_d.id,
                &AddNote {
                    agent: worker_id.clone(),
                    kind: NoteKind::Note,
                    text: format!(
                        "Yielding to {} (PR #321, {pr_url}, head 0e2ceeda) on lease overlap.",
                        task_a.id
                    ),
                },
            )
            .await
            .unwrap();
        worker_client
            .update_task(
                &task_d.id,
                &UpdateTask {
                    status: Some(TaskStatus::Open),
                    ..update_blank(task_d.version)
                },
            )
            .await
            .unwrap();

        let pr = PullRequest {
            url: pr_url.to_owned(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: format!("task/{}", task_a.id),
            head_oid: head.to_owned(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: vec!["rust".into()],
            billing_refused_checks: Vec::new(),
        };

        let detail_a = dispatch_client.task(&task_a.id).await.unwrap();
        let hold = check_shared_pr_merge_gate(
            &board,
            &dispatch_id,
            &dispatch_client,
            &detail_a,
            &pass_a,
            pr_url,
            &pr,
            None,
            &BTreeSet::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            hold,
            SharedPrGateOutcome::Clear,
            "blocked and no-commit yield tasks must NOT hold A's merge: {hold:?}"
        );

        // Positive control: a sibling task parked in Review alongside A (with blockers: [A]
        // via ALONGSIDE_RULE) sharing PR #321 MUST still hold A's merge until it passes!
        let task_e = make_task("Alongside review task E", vec![task_a.id.clone()], true).await;
        worker_client
            .add_note(
                &task_e.id,
                &AddNote {
                    agent: worker_id.clone(),
                    kind: NoteKind::Note,
                    text: format!("Covered by {pr_url} alongside {}.", task_a.id),
                },
            )
            .await
            .unwrap();
        worker_client
            .update_task(
                &task_e.id,
                &UpdateTask {
                    status: Some(TaskStatus::Review),
                    ..update_blank(task_e.version)
                },
            )
            .await
            .unwrap();

        let detail_a = dispatch_client.task(&task_a.id).await.unwrap();
        let hold_alongside = check_shared_pr_merge_gate(
            &board,
            &dispatch_id,
            &dispatch_client,
            &detail_a,
            &pass_a,
            pr_url,
            &pr,
            None,
            &BTreeSet::new(),
        )
        .await
        .unwrap();
        assert!(
            matches!(
                hold_alongside,
                SharedPrGateOutcome::Held(ref r) if r.contains(task_e.id.as_str())
            ),
            "sibling task parked in review alongside A must still hold A's merge: {hold_alongside:?}"
        );

        state.shutdown();
        server_handle.abort();
    }

    #[tokio::test]
    async fn advance_pr_handles_merge_already_in_progress_and_propagates_genuine_errors() {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct ScriptedMergeGh {
            merge_result: Mutex<Option<Result<MergeSubmit>>>,
            after_view: Mutex<Option<PullRequest>>,
            view_calls: AtomicUsize,
        }

        impl Gh for ScriptedMergeGh {
            fn view<'a>(
                &'a self,
                _project: &'a Path,
                _url: &'a str,
            ) -> BoxFuture<'a, Result<PullRequest>> {
                self.view_calls.fetch_add(1, Ordering::SeqCst);
                let pr = self
                    .after_view
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("expected after_view PR");
                Box::pin(async move { Ok(pr) })
            }

            fn ready<'a>(&'a self, _project: &'a Path, _pr: &'a str) -> BoxFuture<'a, Result<()>> {
                panic!("unexpected gh.ready call")
            }

            fn update_branch<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
            ) -> BoxFuture<'a, Result<Updated>> {
                panic!("unexpected gh.update_branch call")
            }

            fn merge<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
                _head: &'a str,
            ) -> BoxFuture<'a, Result<MergeSubmit>> {
                let res = self
                    .merge_result
                    .lock()
                    .unwrap()
                    .take()
                    .expect("expected merge_result");
                Box::pin(async move { res })
            }
        }

        let agent: AgentId = "dispatch:test".parse().unwrap();
        let client = Client::new("http://127.0.0.1:9", "tok".into(), None, None).unwrap();
        let url = "https://github.com/o/r/pull/584";
        let head = "c15d7b41b96fbfa34dc88752c9026807991baefc";
        let merge_commit = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let d = detail(Vec::new(), serde_json::json!([]));
        let t0 = chrono::DateTime::parse_from_rfc3339("2026-12-26T20:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);

        let make_pr = |state: PrState, commit: Option<&str>| PullRequest {
            url: url.to_owned(),
            state,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "task/acme-101".to_owned(),
            head_oid: head.to_owned(),
            cross_repository: false,
            merge_commit: commit.map(str::to_owned),
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: vec!["rust".to_owned()],
            billing_refused_checks: Vec::new(),
        };

        // 1. Merge already in progress -> gh.view sees PrState::Merged -> AdvanceOutcome::Merged.
        let gh_merged = ScriptedMergeGh {
            merge_result: Mutex::new(Some(Ok(MergeSubmit::AlreadyInProgress))),
            after_view: Mutex::new(Some(make_pr(PrState::Merged, Some(merge_commit)))),
            view_calls: AtomicUsize::new(0),
        };
        let mut merges = BTreeMap::new();
        let mut merge = Merge::new(t0);
        let outcome = advance_pr(
            &agent,
            &client,
            &gh_merged,
            Path::new("."),
            &d,
            url,
            make_pr(PrState::Open, None),
            &mut merges,
            &mut merge,
            t0,
        )
        .await
        .unwrap();
        match outcome {
            AdvanceOutcome::Merged(after) => {
                assert_eq!(after.state, PrState::Merged);
                assert_eq!(after.merge_commit.as_deref(), Some(merge_commit));
            }
            other => panic!("expected AdvanceOutcome::Merged, got {other:?}"),
        }
        assert_eq!(gh_merged.view_calls.load(Ordering::SeqCst), 1);

        // 2. Merge already in progress -> gh.view still sees PrState::Open -> AdvanceOutcome::Deferred.
        let gh_open = ScriptedMergeGh {
            merge_result: Mutex::new(Some(Ok(MergeSubmit::AlreadyInProgress))),
            after_view: Mutex::new(Some(make_pr(PrState::Open, None))),
            view_calls: AtomicUsize::new(0),
        };
        let mut merges = BTreeMap::new();
        let mut merge = Merge::new(t0);
        let outcome = advance_pr(
            &agent,
            &client,
            &gh_open,
            Path::new("."),
            &d,
            url,
            make_pr(PrState::Open, None),
            &mut merges,
            &mut merge,
            t0,
        )
        .await
        .unwrap();
        match outcome {
            AdvanceOutcome::Deferred { reason, head_sha } => {
                assert_eq!(reason, MERGE_REASON_ALREADY_IN_PROGRESS);
                assert_eq!(head_sha.as_deref(), Some(head));
            }
            other => panic!("expected AdvanceOutcome::Deferred, got {other:?}"),
        }
        assert_eq!(gh_open.view_calls.load(Ordering::SeqCst), 1);

        // 3. Normal MergeSubmit::Submitted -> still open keeps the original submitted reason.
        let gh_submitted_open = ScriptedMergeGh {
            merge_result: Mutex::new(Some(Ok(MergeSubmit::Submitted))),
            after_view: Mutex::new(Some(make_pr(PrState::Open, None))),
            view_calls: AtomicUsize::new(0),
        };
        let mut merges = BTreeMap::new();
        let mut merge = Merge::new(t0);
        let outcome = advance_pr(
            &agent,
            &client,
            &gh_submitted_open,
            Path::new("."),
            &d,
            url,
            make_pr(PrState::Open, None),
            &mut merges,
            &mut merge,
            t0,
        )
        .await
        .unwrap();
        match outcome {
            AdvanceOutcome::Deferred { reason, head_sha } => {
                assert_eq!(
                    reason,
                    "merge submitted; waiting for GitHub to report merged state"
                );
                assert_eq!(head_sha.as_deref(), Some(head));
            }
            other => panic!("expected AdvanceOutcome::Deferred, got {other:?}"),
        }
        assert_eq!(gh_submitted_open.view_calls.load(Ordering::SeqCst), 1);

        // 4. Genuine gh.merge error propagates as Err without calling gh.view.
        let gh_err = ScriptedMergeGh {
            merge_result: Mutex::new(Some(Err(anyhow::anyhow!(
                "gh pr merge --merge failed: GraphQL: Head branch was modified (mergePullRequest)"
            )))),
            after_view: Mutex::new(None),
            view_calls: AtomicUsize::new(0),
        };
        let mut merges = BTreeMap::new();
        let mut merge = Merge::new(t0);
        let err = advance_pr(
            &agent,
            &client,
            &gh_err,
            Path::new("."),
            &d,
            url,
            make_pr(PrState::Open, None),
            &mut merges,
            &mut merge,
            t0,
        )
        .await
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains(&format!("merging {url}")) && msg.contains("Head branch was modified"),
            "unexpected error: {msg}"
        );
        assert_eq!(gh_err.view_calls.load(Ordering::SeqCst), 0);
    }

    /// Extracts every inline backticked span (`` `...` ``) from `text`, preserving order.
    fn prompt_backtick_spans(text: &str) -> Vec<&str> {
        let mut spans = Vec::new();
        let mut rest = text;
        while let Some((_, after_open)) = rest.split_once('`') {
            let Some((span, after_close)) = after_open.split_once('`') else {
                break;
            };
            spans.push(span);
            rest = after_close;
        }
        spans
    }

    /// Replaces every `<placeholder>` in a prompt format template with a concrete example
    /// value matching the placeholder's name.
    fn instantiate_prompt_template(template: &str) -> std::result::Result<String, String> {
        let mut out = String::with_capacity(template.len() + 32);
        let mut rest = template;
        while let Some((before, after_lt)) = rest.split_once('<') {
            out.push_str(before);
            let Some((placeholder, after_gt)) = after_lt.split_once('>') else {
                return Err(format!("unclosed `<` in prompt template `{template}`"));
            };
            let value = match placeholder.trim().to_ascii_lowercase().as_str() {
                "cmd" | "command" => "cargo test --workspace",
                "exit" | "code" | "exit code" => "0",
                "check" => "deploy/upgrade.sh --yes",
                "headrefoid" | "sha" | "commit" | "head" => {
                    "deadbeef1234567890abcdef1234567890abcdef"
                }
                "pr url" | "url" => "https://github.com/o/r/pull/42",
                "id" | "task id" => "factory-9",
                other => {
                    return Err(format!(
                        "unrecognized placeholder `<{other}>` in prompt template `{template}`"
                    ));
                }
            };
            out.push_str(value);
            rest = after_gt;
        }
        out.push_str(rest);
        Ok(out)
    }

    /// Returns the slice of `text` starting after `start_marker` and stopping before
    /// `end_marker` (if `Some` and present).
    fn prompt_section<'a>(
        text: &'a str,
        start_marker: &str,
        end_marker: Option<&str>,
    ) -> std::result::Result<&'a str, String> {
        let (_, after) = text
            .split_once(start_marker)
            .ok_or_else(|| format!("missing section `{start_marker}`"))?;
        let slice = match end_marker {
            Some(end) => after.split_once(end).map_or(after, |(before, _)| before),
            None => after,
        };
        Ok(slice)
    }

    /// Extracts the note-format example lines directly from `REVIEW_PROMPT`
    /// (`prompts/judges/review.md`) and validates every one against `daemon/judges.rs`'s
    /// parsers (`review_verdict`, `decision_review_verdict`, `reviewed`, `passed_checks`,
    /// `after_merge_checks`, `passed_head`, `tagged`, `tagged_pr`, `passed_pr`,
    /// `has_pr_none`, `noted_pr_none`, `noted_pr_candidates`, `passed_summary`).
    fn validate_review_prompt_formats(prompt: &str) -> std::result::Result<(), String> {
        let on_pass = prompt_section(prompt, "**On pass**:", Some("**On fail**:"))?;
        let on_pass_first_bullet = on_pass
            .split_once("\n- ")
            .map(|(_, rest)| rest.split_once("\n- ").map_or(rest, |(first, _)| first))
            .ok_or_else(|| "missing first bullet in **On pass**:".to_owned())?;
        let on_fail = prompt_section(prompt, "**On fail**:", Some("\n## "))?;

        let mut pass_verdict_line: Option<String> = None;
        let mut check_line: Option<String> = None;
        let mut after_merge_line: Option<String> = None;
        let mut head_line: Option<String> = None;
        let mut pr_url_line: Option<String> = None;
        let mut pr_none_line: Option<String> = None;

        for span in prompt_backtick_spans(on_pass_first_bullet) {
            if !span.contains(':') {
                continue;
            }
            let inst = instantiate_prompt_template(span)?;
            let probe_note = note(
                1,
                "t3:judge",
                NoteKind::Decision,
                &inst,
                "2026-11-08T12:00:00Z",
            );
            if review_verdict(&inst) == Some(ReviewVerdict::Pass) {
                pass_verdict_line = Some(inst);
            } else if !passed_checks(&inst).is_empty() {
                check_line = Some(inst);
            } else if !after_merge_checks(&inst).is_empty() {
                after_merge_line = Some(inst);
            } else if passed_head(&probe_note).is_some() {
                head_line = Some(inst);
            } else if tagged(&inst, "pr").and_then(pull_request_url).is_some() {
                pr_url_line = Some(inst);
            } else if has_pr_none(&inst) {
                pr_none_line = Some(inst);
            } else {
                return Err(format!(
                    "unparsed pass-note format in REVIEW_PROMPT: `{span}` -> `{inst}`"
                ));
            }
        }

        let pass_verdict = pass_verdict_line.ok_or_else(|| {
            "REVIEW_PROMPT **On pass** missing parseable `review: pass`".to_owned()
        })?;
        let check = check_line.ok_or_else(|| {
            "REVIEW_PROMPT **On pass** missing parseable `check: <cmd> => <exit>`".to_owned()
        })?;
        let after_merge = after_merge_line.ok_or_else(|| {
            "REVIEW_PROMPT **On pass** missing parseable `after merge: <check>`".to_owned()
        })?;
        let head = head_line.ok_or_else(|| {
            "REVIEW_PROMPT **On pass** missing parseable `head: <headRefOid>`".to_owned()
        })?;
        let pr_url = pr_url_line.ok_or_else(|| {
            "REVIEW_PROMPT **On pass** missing parseable `pr: <PR URL>`".to_owned()
        })?;
        let pr_none = pr_none_line
            .ok_or_else(|| "REVIEW_PROMPT **On pass** missing parseable `pr: none`".to_owned())?;

        // Every colon-tagged span in **On fail** (and every `review:` span anywhere in
        // REVIEW_PROMPT) must parse with `review_verdict`.
        let mut fail_verdict_line: Option<String> = None;
        for span in prompt_backtick_spans(on_fail) {
            if !span.contains(':') {
                continue;
            }
            let inst = instantiate_prompt_template(span)?;
            match review_verdict(&inst) {
                Some(ReviewVerdict::Fail) => fail_verdict_line = Some(inst),
                Some(ReviewVerdict::Pass | ReviewVerdict::Void) => {}
                None => {
                    return Err(format!(
                        "unparsed fail-note format in REVIEW_PROMPT: `{span}` -> `{inst}`"
                    ));
                }
            }
        }
        let fail_verdict = fail_verdict_line.ok_or_else(|| {
            "REVIEW_PROMPT **On fail** missing parseable `review: fail`".to_owned()
        })?;

        for span in prompt_backtick_spans(prompt) {
            if span
                .trim_start()
                .to_ascii_lowercase()
                .starts_with("review:")
                && review_verdict(span).is_none()
            {
                return Err(format!(
                    "unparsed `review:` format in REVIEW_PROMPT: `{span}`"
                ));
            }
        }

        // End-to-end check on full notes assembled strictly from the prompt-extracted lines.
        let dispatcher: AgentId = "dispatch:mac".parse().unwrap();
        let repos = ["github.com/o/r".to_owned()];
        let before = serde_json::json!([parked("2026-11-08T11:00:00Z")]);
        let worker_note = note(
            1,
            "t3:worker",
            NoteKind::Note,
            "Earlier draft PR https://github.com/o/r/pull/11",
            "2026-11-08T11:05:00Z",
        );
        let judge_started = note(
            2,
            "dispatch:mac",
            NoteKind::Note,
            &format!("{JUDGE_NOTE} thread j1 (agent t3:judge)"),
            "2026-11-08T11:10:00Z",
        );

        let full_pass_text = format!(
            "{pass_verdict}. All acceptance checks verified.\n{check}\n{after_merge}\n{head}\n{pr_url}"
        );
        let full_pass = note(
            3,
            "t3:judge",
            NoteKind::Decision,
            &full_pass_text,
            "2026-11-08T12:00:00Z",
        );
        let full_detail = detail(
            vec![
                worker_note.clone(),
                judge_started.clone(),
                full_pass.clone(),
            ],
            before.clone(),
        );
        if decision_review_verdict(&full_pass) != Some(ReviewVerdict::Pass) {
            return Err(format!(
                "decision_review_verdict failed on `{full_pass_text}`"
            ));
        }
        if !matches!(reviewed(&full_detail, &dispatcher), Reviewed::Passed(n) if n.id == 3) {
            return Err(
                "reviewed() did not return Reviewed::Passed for prompt-derived pass".into(),
            );
        }
        let checks = passed_checks(&full_pass_text);
        if checks.len() != 1
            || checks[0].value != "cargo test --workspace"
            || checks[0].exit_code != Some(0)
        {
            return Err(format!("passed_checks mismatch: {checks:?}"));
        }
        if after_merge_checks(&full_pass_text) != vec!["deploy/upgrade.sh --yes".to_owned()] {
            return Err(format!(
                "after_merge_checks mismatch: {:?}",
                after_merge_checks(&full_pass_text)
            ));
        }
        if passed_head(&full_pass).as_deref() != Some("deadbeef1234567890abcdef1234567890abcdef") {
            return Err(format!(
                "passed_head mismatch: {:?}",
                passed_head(&full_pass)
            ));
        }
        if tagged(&pr_url, "pr") != Some("https://github.com/o/r/pull/42")
            || tagged_pr(&pr_url) != Some("https://github.com/o/r/pull/42")
        {
            return Err(format!("tagged_pr mismatch on `{pr_url}`"));
        }
        if passed_pr(&full_detail, &full_pass, &repos)
            != PassedPr::Url("https://github.com/o/r/pull/42".to_owned())
        {
            return Err(format!(
                "passed_pr did not resolve prompt PR URL: {:?}",
                passed_pr(&full_detail, &full_pass, &repos)
            ));
        }
        let candidates = noted_pr_candidates(&full_detail, &repos);
        if candidates.first()
            != Some(&NotedPrCandidate {
                url: "https://github.com/o/r/pull/42".to_owned(),
                source: NotedPrSource::Explicit,
            })
        {
            return Err(format!(
                "noted_pr_candidates did not mark prompt PR line Explicit: {candidates:?}"
            ));
        }
        if passed_summary(&full_pass_text) != "All acceptance checks verified." {
            return Err(format!(
                "passed_summary failed to strip prompt-derived tags: {:?}",
                passed_summary(&full_pass_text)
            ));
        }

        // `pr: none` extracted from REVIEW_PROMPT overrides earlier worker PR links.
        let none_pass_text =
            format!("{pass_verdict}. No-code report verified.\n{check}\n{pr_none}");
        let none_pass = note(
            3,
            "t3:judge",
            NoteKind::Decision,
            &none_pass_text,
            "2026-11-08T12:00:00Z",
        );
        let none_detail = detail(
            vec![
                worker_note.clone(),
                judge_started.clone(),
                none_pass.clone(),
            ],
            before.clone(),
        );
        if passed_pr(&none_detail, &none_pass, &repos) != PassedPr::None {
            return Err(format!(
                "passed_pr did not treat prompt `{pr_none}` as PassedPr::None"
            ));
        }
        if !has_pr_none(&none_pass_text) {
            return Err(format!("has_pr_none rejected prompt `{pr_none}`"));
        }
        if passed_summary(&none_pass_text) != "No-code report verified." {
            return Err(format!(
                "passed_summary failed to strip prompt `{pr_none}`: {:?}",
                passed_summary(&none_pass_text)
            ));
        }

        // `review: fail` extracted from REVIEW_PROMPT invalidates a standing pass.
        let fail_note = note(
            4,
            "t3:judge",
            NoteKind::Decision,
            &format!("{fail_verdict}: missing test"),
            "2026-11-08T12:05:00Z",
        );
        if decision_review_verdict(&fail_note) != Some(ReviewVerdict::Fail) {
            return Err(format!(
                "decision_review_verdict failed on `{fail_verdict}`"
            ));
        }
        let failed_detail = detail(
            vec![worker_note, judge_started, full_pass, fail_note],
            before,
        );
        if reviewed(&failed_detail, &dispatcher) != Reviewed::Waits {
            return Err("prompt-derived review: fail did not clear standing pass".into());
        }

        Ok(())
    }

    #[test]
    fn review_prompt_note_formats_parse_with_daemon_parsers() {
        // 1. Live `REVIEW_PROMPT` (`prompts/judges/review.md`) parses end-to-end.
        validate_review_prompt_formats(crate::brief::REVIEW_PROMPT).unwrap();

        // 2. Dispatcher-authored `review: void` emitters (never written by review judges)
        //    also parse with `review_verdict`, `decision_review_verdict`, `is_rereview_void_note`,
        //    and `reviewed`.
        let dispatcher: AgentId = "dispatch:mac".parse().unwrap();
        let before = serde_json::json!([parked("2026-11-08T11:00:00Z")]);
        let judge_started = note(
            1,
            "dispatch:mac",
            NoteKind::Note,
            &format!("{JUDGE_NOTE} thread j1 (agent t3:judge)"),
            "2026-11-08T11:10:00Z",
        );
        let pass = note(
            2,
            "t3:judge",
            NoteKind::Decision,
            "review: pass. Verified.\npr: none",
            "2026-11-08T12:00:00Z",
        );

        let reopen_void_text = reopen_passed_task_note("checks failed");
        assert_eq!(review_verdict(&reopen_void_text), Some(ReviewVerdict::Void));
        let reopen_void_dispatch = note(
            3,
            "dispatch:mac",
            NoteKind::Decision,
            &reopen_void_text,
            "2026-11-08T12:10:00Z",
        );
        assert_eq!(
            decision_review_verdict(&reopen_void_dispatch),
            Some(ReviewVerdict::Void)
        );
        assert!(!is_rereview_void_note(&reopen_void_dispatch));
        assert_eq!(
            reviewed(
                &detail(
                    vec![judge_started.clone(), pass.clone(), reopen_void_dispatch],
                    before.clone(),
                ),
                &dispatcher,
            ),
            Reviewed::Withdrawn
        );
        // Non-dispatcher authorship of `review: void` is ignored.
        let reopen_void_judge = note(
            3,
            "t3:judge",
            NoteKind::Decision,
            &reopen_void_text,
            "2026-11-08T12:10:00Z",
        );
        assert_eq!(decision_review_verdict(&reopen_void_judge), None);

        let rereview_void_text = format!("{REVIEW_VOID_REREVIEW_PREFIX} PR head moved.");
        assert_eq!(
            review_verdict(&rereview_void_text),
            Some(ReviewVerdict::Void)
        );
        let rereview_void = note(
            3,
            "dispatch:mac",
            NoteKind::Decision,
            &rereview_void_text,
            "2026-11-08T12:10:00Z",
        );
        assert_eq!(
            decision_review_verdict(&rereview_void),
            Some(ReviewVerdict::Void)
        );
        assert!(is_rereview_void_note(&rereview_void));
        assert_eq!(
            reviewed(
                &detail(vec![judge_started, pass, rereview_void], before),
                &dispatcher,
            ),
            Reviewed::Waits
        );

        // 3. Guard against vacuous passes: mutating any format in `REVIEW_PROMPT` must fail.
        for (old, broken) in [
            ("`review: pass`", "`review: approved`"),
            ("`review: fail`", "`review: rejected`"),
            ("`check: <cmd> => <exit>`", "`check: <cmd> -> <exit>`"),
            ("`check: <cmd> => <exit>`", "`checks: <cmd> => <exit>`"),
            ("`after merge: <check>`", "`post merge: <check>`"),
            ("`head: <headRefOid>`", "`sha: <headRefOid>`"),
            ("`pr: <PR URL>`", "`pull: <PR URL>`"),
            ("`pr: none`", "`pr: n/a`"),
        ] {
            let mutated = crate::brief::REVIEW_PROMPT.replace(old, broken);
            assert_ne!(
                mutated,
                crate::brief::REVIEW_PROMPT,
                "mutation target {old} missing from REVIEW_PROMPT"
            );
            assert!(
                validate_review_prompt_formats(&mutated).is_err(),
                "mutating {old} -> {broken} should fail format validation"
            );
        }
    }

    #[test]
    fn other_judge_and_worker_prompt_note_formats_parse_with_daemon_parsers() {
        let repos = ["github.com/o/r".to_owned()];

        // 1. `AFTER_MERGE_PROMPT` (`prompts/judges/after-merge.md`): every pass/fail note
        //    format parses with `daemon/judges.rs`'s parsers.
        let am_pass = prompt_section(
            crate::brief::AFTER_MERGE_PROMPT,
            "**On pass**:",
            Some("**On fail**:"),
        )
        .unwrap();
        let am_fail =
            prompt_section(crate::brief::AFTER_MERGE_PROMPT, "**On fail**:", None).unwrap();

        let mut am_pass_verdict = None;
        let mut am_check = None;
        let mut am_pr_url = None;
        let mut am_pr_none = None;
        let mut am_after_merge_tag = None;
        for span in prompt_backtick_spans(am_pass) {
            if !span.contains(':') {
                continue;
            }
            let inst = instantiate_prompt_template(span).unwrap();
            if review_verdict(&inst) == Some(ReviewVerdict::Pass) {
                am_pass_verdict = Some(inst);
            } else if !passed_checks(&inst).is_empty() {
                am_check = Some(inst);
            } else if tagged(&inst, "pr").and_then(pull_request_url).is_some() {
                am_pr_url = Some(inst);
            } else if has_pr_none(&inst) {
                am_pr_none = Some(inst);
            } else if !after_merge_checks(&format!("{inst} deploy/upgrade.sh --yes")).is_empty() {
                am_after_merge_tag = Some(inst);
            } else {
                panic!("unparsed pass-note format in AFTER_MERGE_PROMPT: `{span}` -> `{inst}`");
            }
        }
        let am_pass_verdict = am_pass_verdict.expect("AFTER_MERGE_PROMPT missing `review: pass`");
        let am_check =
            am_check.expect("AFTER_MERGE_PROMPT missing `check: <command> => <exit code>`");
        let am_pr_url = am_pr_url.expect("AFTER_MERGE_PROMPT missing `pr: <PR URL>`");
        let am_pr_none = am_pr_none.expect("AFTER_MERGE_PROMPT missing `pr: none`");
        assert!(
            am_after_merge_tag.is_some(),
            "AFTER_MERGE_PROMPT missing `after merge:` tag"
        );

        let am_note_text = format!("{am_pass_verdict}. Deployed.\n{am_check}\n{am_pr_url}");
        let am_note = note(
            5,
            "t3:judge2",
            NoteKind::Decision,
            &am_note_text,
            "2026-11-08T12:20:00Z",
        );
        assert_eq!(review_verdict(&am_note_text), Some(ReviewVerdict::Pass));
        assert_eq!(passed_checks(&am_note_text).len(), 1);
        assert_eq!(
            passed_pr(
                &detail(vec![am_note.clone()], serde_json::json!([])),
                &am_note,
                &repos
            ),
            PassedPr::Url("https://github.com/o/r/pull/42".to_owned())
        );
        assert_eq!(passed_summary(&am_note_text), "Deployed.");
        assert!(has_pr_none(&am_pr_none));

        let am_fail_verdicts: Vec<_> = prompt_backtick_spans(am_fail)
            .into_iter()
            .filter(|s| s.trim_start().to_ascii_lowercase().starts_with("review:"))
            .map(|s| {
                review_verdict(s)
                    .unwrap_or_else(|| panic!("unparsed `review:` in AFTER_MERGE_PROMPT: `{s}`"))
            })
            .collect();
        assert!(
            am_fail_verdicts.contains(&ReviewVerdict::Fail),
            "AFTER_MERGE_PROMPT **On fail** missing parseable `review: fail`"
        );

        // 2. `VERDICT_PROMPT` & `CURATE_PROMPT` (`verdict:` and tentative decline/cut formats).
        for (name, prompt) in [
            ("VERDICT_PROMPT", crate::brief::VERDICT_PROMPT),
            ("CURATE_PROMPT", crate::brief::CURATE_PROMPT),
        ] {
            let prefix = prompt_backtick_spans(prompt)
                .into_iter()
                .find(|s| s.eq_ignore_ascii_case("verdict:"))
                .unwrap_or_else(|| panic!("{name} missing `verdict:` tag"));
            let accept_note = note(
                1,
                "t3:judge",
                NoteKind::Decision,
                &format!("{prefix} accept — verified"),
                "2026-11-08T12:00:00Z",
            );
            assert_eq!(legacy_verdict_vote(&accept_note), Some(true), "{name}");
            assert!(is_non_work_decision_note(&accept_note), "{name}");
            for negative in ["decline — duplicate", "merge factory-1"] {
                let neg_note = note(
                    2,
                    "t3:judge",
                    NoteKind::Decision,
                    &format!("{prefix} {negative}"),
                    "2026-11-08T12:01:00Z",
                );
                assert_eq!(
                    legacy_verdict_vote(&neg_note),
                    Some(false),
                    "{name}: {negative}"
                );
                assert!(is_non_work_decision_note(&neg_note), "{name}: {negative}");
            }
        }
        let tentative_decline = prompt_backtick_spans(crate::brief::VERDICT_PROMPT)
            .into_iter()
            .find(|s| s.to_ascii_lowercase().starts_with("verdict: tentative"))
            .expect("VERDICT_PROMPT missing `verdict: tentative decline`");
        let td_note = note(
            3,
            "t3:judge",
            NoteKind::Decision,
            tentative_decline,
            "2026-11-08T12:02:00Z",
        );
        assert_eq!(legacy_verdict_vote(&td_note), Some(false));
        assert!(is_non_work_decision_note(&td_note));

        let tentative_cut = prompt_backtick_spans(crate::brief::VERDICT_PROMPT)
            .into_iter()
            .find(|s| s.eq_ignore_ascii_case("tentative cut"))
            .expect("VERDICT_PROMPT missing `tentative cut`");
        let tc_note = note(
            4,
            "t3:judge",
            NoteKind::Decision,
            &format!("verdict: {tentative_cut}"),
            "2026-11-08T12:03:00Z",
        );
        assert_eq!(legacy_verdict_vote(&tc_note), Some(false));
        assert!(is_non_work_decision_note(&tc_note));

        // 3. `GOAL_PROMPT` (`goal review:` is a non-work decision note and never a review verdict).
        let goal_prefix = prompt_backtick_spans(crate::brief::GOAL_PROMPT)
            .into_iter()
            .find(|s| s.eq_ignore_ascii_case("goal review:"))
            .expect("GOAL_PROMPT missing `goal review:` tag");
        let goal_note = note(
            1,
            "t3:judge",
            NoteKind::Decision,
            &format!("{goal_prefix} pass — nothing remains"),
            "2026-11-08T12:00:00Z",
        );
        assert!(is_non_work_decision_note(&goal_note));
        assert_eq!(review_verdict(&goal_note.text), None);

        // 4. `WORKER_PROMPT` (`pr: none` parses with `has_pr_none` and `noted_pr_none`).
        let worker_pr_none = prompt_backtick_spans(crate::brief::WORKER_PROMPT)
            .into_iter()
            .find(|s| has_pr_none(s))
            .expect("WORKER_PROMPT missing parseable `pr: none`");
        let worker_note = note(
            1,
            "t3:worker",
            NoteKind::Note,
            &format!("Config updated and verified.\n{worker_pr_none}"),
            "2026-11-08T12:00:00Z",
        );
        assert!(noted_pr_none(
            &detail(vec![worker_note], serde_json::json!([])),
            &repos
        ));
    }
}
