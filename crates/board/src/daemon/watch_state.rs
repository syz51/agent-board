//! Persisted daemon watch state, wake/worker/run records, and lenient deserializers.

use super::*;

/// What the daemon remembers between runs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WatchState {
    /// The last event handled.
    pub last_seq: Option<i64>,
    /// Events whose handling failed on a transient error, retried on the reconcile tick.
    #[serde(default)]
    pub retry: Vec<Event>,
    /// Wake-ups not sent yet, by agent: held while the agent runs or is paused, or kept
    /// after a failed send. Saved so a restart does not lose them; an entry this version
    /// cannot read is skipped rather than resetting the rest of the state.
    #[serde(default, deserialize_with = "lenient_queues")]
    pub wakes: BTreeMap<AgentId, WakeQueue>,
    /// The wake-up messages to each agent whose send timed out, until a flush finds them
    /// in the thread or owes what they carried again (see [`UnsureWakes`]). Read leniently
    /// like `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_unsure",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub unsure_wakes: BTreeMap<AgentId, UnsureWakes>,
    /// The reset the Claude agents' wake-ups last waited for while a usage window was full
    /// ([`Usage::full_until`]), or when that hold ended, if before its reset: those
    /// wake-ups live from it on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_full_until: Option<Timestamp>,
    /// Worker threads this device's dispatcher started on daemon-dispatch boards, by task,
    /// while each holds a slot. Saved before `t3 thread start` runs, so a start the daemon did not live to finish is
    /// found again.
    /// Read leniently like `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_workers",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub workers: BTreeMap<TaskId, Worker>,
    /// Tasks whose worker stopped without parking them, or whose start failed, and when
    /// another worker may start (see [`WORKER_RETRY`]). Read leniently like `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_worker_retry",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub worker_retry: BTreeMap<TaskId, Timestamp>,
    /// Tasks whose worker gave them back to `open` while other tasks were in `doing` or
    /// `review` (a lease overlap, `prompts/worker.md` step 3; tasks in `review` keep their
    /// leases), with those tasks: no worker starts for one until a task in its set leaves
    /// `doing` and `review`. Read leniently like `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_worker_skips",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub worker_skips: BTreeMap<TaskId, BTreeSet<TaskId>>,
    /// Empty worker worktrees waiting for their own stopped-worker thread to finish before
    /// safe worktree and local `task/*` branch removal (`agent-board-668`). Read leniently
    /// like `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_pending_empty_worktrees",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub pending_empty_worktrees: Vec<PendingEmptyWorktreeCleanup>,
    /// The last usage-limit stop of each agent (its move to `paused`), kept for
    /// [`USAGE_STOP_KEPT`]: a further worker starts beside the tasks in progress only when
    /// no agent of the board stopped since they started. Read leniently like `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_usage_stops",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub usage_stops: BTreeMap<AgentId, Timestamp>,
    /// The holds by the device limit that the device's trail file has, and when each was
    /// written, until their task or judge starts or [`HOLD_KEPT`] passes: `worker <task>`
    /// and `judge <title>`, with ` unread` for a hold on a T3 that listed no threads. Saved
    /// so a restart writes no second line for a hold it recorded. Read leniently like
    /// `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_holds",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub holds: BTreeMap<String, Timestamp>,
    /// The tasks that carry a note of the device limit holding them, and when it was
    /// written, kept like `holds`.
    #[serde(
        default,
        deserialize_with = "lenient_hold_notes",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub hold_notes: BTreeMap<TaskId, Timestamp>,
    /// The first idle notice of each task in `doing` on a board this device dispatches: the
    /// server's repeat of the same spell releases the task when its owner is still away.
    /// Read leniently like `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_idle_notices",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub idle_notices: BTreeMap<TaskId, IdleNotice>,
    /// Steps the dispatcher owes for agents it cannot wake, done on its next reconcile.
    /// Those this version cannot read are skipped.
    #[serde(
        default,
        deserialize_with = "lenient_owed",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub owed: Vec<Owed>,
    /// The judge threads the dispatcher started, until their judge ends. Those this
    /// version cannot read are skipped.
    #[serde(
        default,
        deserialize_with = "judges::lenient_judges",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub judges: Vec<JudgeRun>,
    /// Tasks whose judge ended, by `<kind>:<task>` (`goal:<board>` for a goal review): no
    /// judge of that kind starts for them again until the retry passes or the task
    /// changes. Read leniently like `wakes`.
    #[serde(
        default,
        deserialize_with = "judges::lenient_judge_retry",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub judge_retry: BTreeMap<String, JudgeRetry>,
    /// The pull requests of the reviewed tasks the dispatcher closes, by task. Read
    /// leniently like `wakes`.
    #[serde(
        default,
        deserialize_with = "judges::lenient_merges",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub merges: BTreeMap<TaskId, Merge>,
    /// Active pull-claimed managed runs supervised by this daemon until completion or
    /// failure (`docs/SCHEDULER_DESIGN.md`, Section 3.3). Read leniently like `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_managed_runs",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub managed_runs: BTreeMap<RunId, ManagedRun>,
    /// Boards this device dispatches where a task was finished since the last goal
    /// review, mapped to the finished task that made the review due (when known): their
    /// goal review is due once nothing is ready or in progress.
    #[serde(
        default,
        deserialize_with = "lenient_goal_due",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub goal_due: BTreeMap<BoardSlug, Option<TaskId>>,
    /// Per-board pause-interruption records for boards currently paused, ensuring each
    /// active run or held T3 thread is cancelled/interrupted at most once per pause spell
    /// and re-armed only after the board resumes (`agent-board-696`). Read leniently like
    /// `wakes`.
    #[serde(
        default,
        deserialize_with = "lenient_pause_interrupts",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub pause_interrupts: BTreeMap<BoardSlug, PauseInterruptState>,
}

/// A live T3 thread stopped during a board's pause spell (by daemon interrupt or hook
/// halt), queued for a resume wake-up when the board returns to `active` (`agent-board-619`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoppedThread {
    pub stopped_at: Timestamp,
    pub cause: String,
    #[serde(default)]
    pub closing_step_ran: bool,
}

/// Which active runs and held T3 threads on this device have already been cancelled or
/// interrupted for a board's current pause spell (`agent-board-696`, `agent-board-619`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PauseInterruptState {
    /// When this pause spell began (from the `board_updated` event or `Board::paused_at`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_at: Option<Timestamp>,
    /// Managed run ids already cancelled during this pause spell.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub runs: BTreeSet<RunId>,
    /// Held T3 thread ids already interrupted (or cancelled as managed runs) during this
    /// pause spell.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub threads: BTreeSet<String>,
    /// T3 thread ids of cancelled managed runs whose worktrees were cleaned up (skipped by
    /// `board resume` wake-ups).
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub cancelled_run_threads: BTreeSet<String>,
    /// Live T3 threads stopped during this pause spell (by daemon interrupt or hook halt)
    /// to wake when the board returns to `active`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub stopped_threads: BTreeMap<AgentId, StoppedThread>,
}

/// One pull-claimed managed [`board_proto::Run`] currently supervised by this daemon.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagedRun {
    pub run_id: RunId,
    pub board: BoardSlug,
    pub kind: RunKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<TaskId>,
    pub runner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// Target repository key resolved for this run, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    /// Local repository root folder where this run was launched, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub cost_units: u32,
    pub title: String,
    pub started_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_renewed_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<Timestamp>,
    #[serde(default)]
    pub noted: bool,
    /// True while the server `Run` is in `waiting_external` (e.g., a blocked worker waiting
    /// on an ask answer) so `renew_runs` transitions it back to `running` once active again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waiting_external: bool,
    /// Last `Runner::poll_events` sequence number successfully pushed to `POST /v1/runs/{id}/events`,
    /// persisted in `daemon.db` so restarts never skip or duplicate live run events.
    #[serde(default)]
    pub last_event_seq: u64,
}

/// `telemetry_outbox.kind` for pending run transcript archival jobs.
pub const TELEMETRY_KIND_TRANSCRIPT_ARCHIVE: &str = "transcript_archive";

/// First retry delay (seconds) for failed transcript archive uploads in `telemetry_outbox`.
pub(super) const ARCHIVE_RETRY_FIRST_SECS: i64 = 30;
/// Maximum retry delay (seconds) for exponential backoff in `telemetry_outbox` (1 hour).
pub(super) const ARCHIVE_RETRY_MAX_SECS: i64 = 3600;
/// Maximum archive attempts per queued transcript before recording a Trail Rule drop and
/// keeping the local file for [`UNARCHIVED_TRANSCRIPT_LOCAL_RETENTION`].
/// Backoff delays (`30s -> 60s -> 120s -> 240s -> 480s -> 960s -> 1920s`) span ~63.5 minutes.
pub(super) const ARCHIVE_MAX_ATTEMPTS: u32 = 8;
/// Minimum interval between `WARN` summaries emitted for transcript archive failures so
/// prolonged storage/network slowness cannot trigger a `watch.log` warn storm.
pub(super) const ARCHIVE_WARN_SUMMARY_EVERY: TimeDelta = TimeDelta::minutes(15);
/// `daemon.db` `kv_state` key persisting run IDs whose transcript archive retries have been
/// exhausted so reconnects and restarts do not re-enqueue them infinitely.
pub(super) const KV_EXHAUSTED_TRANSCRIPT_ARCHIVES: &str = "exhausted_transcript_archives";
/// Maximum due `telemetry_outbox` items attempted in a single flush tick.
pub(super) const ARCHIVE_MAX_PER_TICK: u32 = 4;
/// Maximum validated length of a `transcript_uri` recorded via `PATCH /v1/runs/{id}`.
pub(super) const TRANSCRIPT_URI_MAX_CHARS: usize = 1_000;
/// Bounded concurrency for `Daemon::renew_runs` status probes + lease renewal PATCHes so one
/// stalled runner/T3 check never starves other managed runs' 180s leases.
pub(super) const RENEW_RUNS_CONCURRENCY: usize = 8;
/// How often periodic local SQLite + transcript pruning runs.
pub(super) const LOCAL_PRUNE_INTERVAL: TimeDelta = TimeDelta::hours(1);
/// Local retention grace after a transcript has already been archived remotely.
pub(super) const ARCHIVED_TRANSCRIPT_LOCAL_GRACE: TimeDelta = TimeDelta::hours(1);
/// Local retention window for unarchived transcripts (e.g. when `[archive]` is disabled).
pub(super) const UNARCHIVED_TRANSCRIPT_LOCAL_RETENTION: TimeDelta = TimeDelta::days(14);

/// Durable outbox payload for uploading a terminal run's transcript and recording
/// `transcript_uri` + `transcript_sha256` on the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptArchiveJob {
    pub run_id: RunId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub board: Option<BoardSlug>,
    pub file: PathBuf,
    pub sha256: String,
    /// Cached URI once upload succeeds so a retry after a transient server PATCH error does
    /// not re-upload the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uploaded_uri: Option<String>,
}

/// The server's first notice that a task's owner is away from it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IdleNotice {
    pub away: AgentId,
    /// Since when the owner has been away, as the notice says.
    pub since: Timestamp,
    /// When the notice came.
    pub noticed: Timestamp,
}

/// A step the dispatcher of a board owes for an agent no device can wake
/// (`docs/DESIGN.md`, "Daemon dispatch", Routing).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum Owed {
    /// An ask answered whose asker is gone: a `decision` note with the answer on its task,
    /// then the task back to `open`. `check_gone` when nothing has shown yet that the
    /// asker is gone: the step is done only when it has ended or is unknown.
    Answer {
        board: BoardSlug,
        ask: i64,
        asker: AgentId,
        check_gone: bool,
        /// Whether the note is on the task, so a retry does not add it twice.
        #[serde(default)]
        noted: bool,
        at: Timestamp,
    },
    /// An owner still away at the repeat of the idle notice, or whose thread is gone: the
    /// task back to `open` with a note naming its old thread and branch.
    Release {
        board: BoardSlug,
        task: TaskId,
        away: AgentId,
        since: Timestamp,
        noticed: Timestamp,
        #[serde(default)]
        noted: bool,
        at: Timestamp,
    },
}

impl Owed {
    pub(super) fn board(&self) -> &BoardSlug {
        match self {
            Owed::Answer { board, .. } | Owed::Release { board, .. } => board,
        }
    }

    pub(super) fn at(&self) -> Timestamp {
        match self {
            Owed::Answer { at, .. } | Owed::Release { at, .. } => *at,
        }
    }

    /// Whether `other` is the same step: the same ask, or the same task.
    pub(super) fn same(&self, other: &Owed) -> bool {
        match (self, other) {
            (Owed::Answer { ask: a, .. }, Owed::Answer { ask: b, .. }) => a == b,
            (Owed::Release { task: a, .. }, Owed::Release { task: b, .. }) => a == b,
            _ => false,
        }
    }
}

/// A worker thread the dispatcher started for one task. It holds one of the board's
/// `parallel_tasks` slots until it parks the task, or stops without claiming it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Worker {
    /// Its thread or runner-native session id; `None` until `Runner::spawn` returns. A start
    /// the daemon did not live to finish is found by `title` among the threads created since
    /// `started_at` (for T3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<String>,
    pub title: String,
    /// The branch of its worktree, when it runs in one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Target repository key resolved for this worker, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    /// Local repository root folder where this worker was launched, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<PathBuf>,
    /// Runner kind that owns this worker (`"t3"` when omitted in older state files).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
    /// Pre-assigned or resolved board [`AgentId`] when it differs from `<runner>:<thread>`
    /// (for example ACP runs whose `BOARD_AGENT` is pre-assigned before spawning so `board mcp`
    /// inherits it at startup).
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
    /// Weighted resource units accounted in `daemon.db`'s `resource_ledger`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_units: Option<u32>,
    pub started_at: Timestamp,
    /// Whether it has claimed the task: from then on, the task leaving its `doing` frees
    /// the slot.
    #[serde(default)]
    pub claimed: bool,
    /// Whether its thread is noted on the task.
    #[serde(default)]
    pub noted: bool,
}

/// A task that holds one of a board's slots, as the dispatcher counts them.
#[derive(Debug, Clone)]
pub(super) struct InProgress {
    /// `None` when it could not be read: nothing starts beside it then.
    pub(super) task: Option<Task>,
    /// When it started: its worker's start, else its last update.
    pub(super) since: Timestamp,
}

/// An ended worker whose empty worktree and local `task/*` branch are waiting for its own
/// thread to finish running before safe removal (`agent-board-668`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingEmptyWorktreeCleanup {
    pub board: BoardSlug,
    pub task: TaskId,
    pub project: PathBuf,
    pub branch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
    /// True once a board note has been recorded for keeping this worktree while its thread is
    /// still running (Trail Rule: once per cause).
    #[serde(default)]
    pub kept_noted: bool,
    pub queued_at: Timestamp,
}

/// What became of a worker the dispatcher follows.
#[derive(Debug, Clone)]
pub(super) enum Followed {
    /// It holds its slot: it has its task in `doing`, or may still claim it. `task` is
    /// `None` when the task could not be read.
    Holds {
        task: Option<Box<Task>>,
        since: Timestamp,
    },
    /// It claimed its task and gave it back to `open`.
    Left,
    /// It stopped without claiming its task.
    Unclaimed,
    /// It claimed its task and moved it out of `doing` (for example `review`, `blocked`, or
    /// `done`).
    Freed,
}

/// Whether no task in progress waits on `task`. A ready task waits on none of them: the
/// server counts a task ready only once its blockers are done.
pub(super) fn independent(task: &Task, in_progress: &BTreeMap<TaskId, InProgress>) -> bool {
    !in_progress
        .values()
        .filter_map(|p| p.task.as_ref())
        .any(|p| p.blockers.contains(&task.id))
}

/// What one owed step came to.
pub(super) enum Paid {
    /// It set this task `open`.
    Opened(TaskId),
    /// It is done, or has nothing left to do.
    Nothing,
    /// It waits for a later reconcile.
    Later,
}

/// The wake-up messages to one agent whose send timed out: T3 may or may not have
/// delivered them. A flush looks for each one's [`wake_marker`] in the thread
/// [`SEND_CHECK_AFTER`] after its send, and holds the agent's next lines until then, so
/// they go out with what is owed again. Found, a message is settled; missing while no run
/// of the thread may still take it, what it carried is owed again, once: its wake-ups are
/// queued again (see [`Wake::resent`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UnsureWakes {
    #[serde(default)]
    pub messages: Vec<UnsureMessage>,
    /// The thread is not read again before this: it was busy, or a check failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_after: Option<Timestamp>,
    /// The delay after the last failed check, doubled per failure; none once a check
    /// worked. While set, the agent's next lines are not held for a check: a T3 that
    /// cannot be read must not hold up every wake-up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_delay_secs: Option<i64>,
}

impl UnsureWakes {
    /// Whether the agent's next lines wait for a check: a message is not looked for yet,
    /// and no check has failed.
    pub fn holds(&self, now: Timestamp) -> bool {
        self.failed_delay_secs.is_none()
            && self
                .messages
                .iter()
                .any(|m| now - m.since < SEND_CHECK_AFTER)
    }

    /// Whether a flush reads the thread now: a message is due, and no wait is on.
    pub(super) fn read_due(&self, now: Timestamp) -> bool {
        self.read_after.is_none_or(|after| now >= after)
            && self
                .messages
                .iter()
                .any(|m| now - m.since >= SEND_CHECK_AFTER)
    }
}

/// A wake-up message whose send timed out, by what it carried for the first time; the text
/// itself is never kept.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UnsureMessage {
    /// The [`wake_digest`] its marker names.
    pub digest: String,
    /// Its wake-ups not sent twice already.
    #[serde(
        default,
        deserialize_with = "lenient_wakes",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub wakes: Vec<Wake>,
    /// When the send that may have delivered it ran.
    pub since: Timestamp,
}

impl UnsureMessage {
    pub(super) fn is_empty(&self) -> bool {
        self.wakes.is_empty()
    }
}

/// One agent's wake-ups not sent yet.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WakeQueue {
    #[serde(default, deserialize_with = "lenient_wakes")]
    pub wakes: Vec<Wake>,
    /// Set after a failed send: nothing is sent before `retry_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff: Option<Backoff>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Backoff {
    pub delay_secs: i64,
    pub retry_at: Timestamp,
    /// Set after a failed agent lookup, which is not tried again before `retry_at`. After a
    /// failed send, only the send waits: the agent is still checked, so its answers are
    /// passed on and expired lines go.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub lookup: bool,
}

/// A queued wake-up: what it is about, checked again and rendered when it is sent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Wake {
    pub board: BoardSlug,
    pub about: WakeAbout,
    pub queued_at: Timestamp,
    /// An answer whose asker cannot be woken now, already passed on to the dispatcher.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub forwarded: bool,
    /// Queued again after a send that timed out never reached the thread: one more send
    /// that times out counts as delivered, so a wake-up is sent at most twice.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resent: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WakeAbout {
    /// For the owner of the blocked `task`: `done` was its last blocker not done. The line
    /// names only the task, so two blockers done close together make one line.
    Unblocked { done: TaskId, task: TaskId },
    /// For `asker`: the user answered its ask.
    Answered { ask: i64, asker: AgentId },
    /// For `away`: the server noticed at `noticed` that it, the owner of `task` in `doing`,
    /// has been away from it since `since`.
    Idle {
        task: TaskId,
        away: AgentId,
        since: Timestamp,
        noticed: Timestamp,
    },
    /// A server-routed sticky wake (`GET /v1/devices/{name}/wakes`) persisted in
    /// `daemon.db`'s `unsure_sends` before delivery via `Runner::send`.
    Sticky { wake_id: i64, wake_kind: String },
    /// For a T3 thread stopped while `board` was paused (by daemon interrupt or hook halt):
    /// wakes it on `board resume` so its first step is to write its handoff and file
    /// findings from its transcript before continuing (`agent-board-619`).
    Resumed {
        stopped_at: Timestamp,
        cause: String,
        #[serde(default)]
        closing_step_ran: bool,
    },
}

impl WakeAbout {
    /// Its kind, as `watch.log` names it.
    pub(super) fn kind(&self) -> &'static str {
        match self {
            Self::Unblocked { .. } => "unblocked",
            Self::Answered { .. } => "answered",
            Self::Idle { .. } => "idle",
            Self::Sticky { .. } => "sticky",
            Self::Resumed { .. } => "resumed",
        }
    }

    /// Whether this wake-up is urgent and should steer an active turn mid-flight
    /// (`SendMode::Auto`) rather than waiting for the running-agent hold or queueing behind it.
    pub(super) fn is_urgent(&self) -> bool {
        matches!(self, Self::Answered { .. })
    }

    /// Whether this wake-up is an away-from-doing idle notice targeting `agent`.
    pub(super) fn is_idle_for(&self, agent: &AgentId) -> bool {
        matches!(self, Self::Idle { away, .. } if away == agent)
    }
}

/// Delivery mode for a server-routed sticky wake kind (`answered`, `steer`, ...).
pub(super) fn sticky_wake_send_mode(kind: &str) -> SendMode {
    match kind {
        "answered" | "steer" => SendMode::Auto,
        _ => SendMode::Queue,
    }
}

/// Each agent's queue read on its own, so one this version cannot read (a newer kind, a
/// damaged entry) is skipped instead of failing the whole state file.
pub(super) fn lenient_queues<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<AgentId, WakeQueue>, D::Error> {
    let mut queues: BTreeMap<AgentId, WakeQueue> =
        lenient_by_key(serde_json::Value::deserialize(d)?, "the wake-ups");
    queues.retain(|_, queue| !queue.wakes.is_empty());
    Ok(queues)
}

/// Each agent's timed-out wake-up message read on its own, like [`lenient_queues`].
pub(super) fn lenient_unsure<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<AgentId, UnsureWakes>, D::Error> {
    let mut unsure: BTreeMap<AgentId, UnsureWakes> = lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the timed-out wake-up messages",
    );
    unsure.retain(|_, u| !u.messages.is_empty());
    Ok(unsure)
}

/// Each worker read on its own, like [`lenient_queues`].
pub(super) fn lenient_workers<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<TaskId, Worker>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the worker",
    ))
}

/// Each task's retry time read on its own, like [`lenient_queues`].
pub(super) fn lenient_worker_retry<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<TaskId, Timestamp>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the worker retry",
    ))
}

/// Each task's skip read on its own, like [`lenient_queues`].
pub(super) fn lenient_worker_skips<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<TaskId, BTreeSet<TaskId>>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the worker skip",
    ))
}

/// Each recorded hold read on its own, like [`lenient_queues`].
pub(super) fn lenient_holds<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<String, Timestamp>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the recorded hold",
    ))
}

/// Each task's note of a hold read on its own, like [`lenient_queues`].
pub(super) fn lenient_hold_notes<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<TaskId, Timestamp>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the note of a hold",
    ))
}

/// Each agent's usage-limit stop read on its own, like [`lenient_queues`].
pub(super) fn lenient_usage_stops<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<AgentId, Timestamp>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the usage-limit stop",
    ))
}

/// Each task's idle notice read on its own, like [`lenient_queues`].
pub(super) fn lenient_idle_notices<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<TaskId, IdleNotice>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the idle notice",
    ))
}

/// Each managed run read on its own, like [`lenient_queues`].
pub(super) fn lenient_managed_runs<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<RunId, ManagedRun>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the managed run",
    ))
}

/// Each pause-interruption record read on its own, like [`lenient_queues`].
pub(super) fn lenient_pause_interrupts<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<BoardSlug, PauseInterruptState>, D::Error> {
    Ok(lenient_by_key(
        serde_json::Value::deserialize(d)?,
        "the pause interrupt record",
    ))
}

/// Reads `goal_due` from either the current `{board: task_id | null}` map or the legacy
/// `[board, ...]` array, skipping unreadable entries.
pub(super) fn lenient_goal_due<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<BoardSlug, Option<TaskId>>, D::Error> {
    match serde_json::Value::deserialize(d)? {
        serde_json::Value::Object(entries) => Ok(entries
            .into_iter()
            .filter_map(|(key, val)| match key.parse::<BoardSlug>() {
                Ok(slug) => match serde_json::from_value::<Option<TaskId>>(val) {
                    Ok(task) => Some((slug, task)),
                    Err(_) => {
                        tracing::warn!(
                            "watch state: skipped unreadable goal_due task for {slug}; keeping board due"
                        );
                        Some((slug, None))
                    }
                },
                Err(_) => {
                    tracing::warn!(
                        "watch state: skipped unreadable goal_due board {key}"
                    );
                    None
                }
            })
            .collect()),
        serde_json::Value::Array(items) => Ok(items
            .into_iter()
            .filter_map(|item| match serde_json::from_value::<BoardSlug>(item) {
                Ok(slug) => Some((slug, None)),
                Err(_) => {
                    tracing::warn!("watch state: skipped unreadable legacy goal_due board");
                    None
                }
            })
            .collect()),
        _ => Ok(BTreeMap::new()),
    }
}

/// Owed steps read one by one; those this version cannot read are skipped.
pub(super) fn lenient_owed<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Owed>, D::Error> {
    let serde_json::Value::Array(steps) = serde_json::Value::deserialize(d)? else {
        return Ok(Vec::new());
    };
    Ok(steps
        .into_iter()
        .filter_map(|step| match serde_json::from_value(step) {
            Ok(step) => Some(step),
            Err(_) => {
                tracing::warn!("watch state: skipped an owed step this version cannot read");
                None
            }
        })
        .collect())
}

/// Pending empty-worker worktree cleanup entries read one by one; unreadable entries are
/// skipped so a partial upgrade never drops the rest of watch state.
pub(super) fn lenient_pending_empty_worktrees<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Vec<PendingEmptyWorktreeCleanup>, D::Error> {
    let serde_json::Value::Array(entries) = serde_json::Value::deserialize(d)? else {
        return Ok(Vec::new());
    };
    Ok(entries
        .into_iter()
        .filter_map(|entry| match serde_json::from_value(entry) {
            Ok(entry) => Some(entry),
            Err(_) => {
                tracing::warn!(
                    "watch state: skipped a pending empty worktree cleanup entry this version cannot read"
                );
                None
            }
        })
        .collect())
}

/// The entries of `value`, an object by agent or task id, that this version can read;
/// `what` names an entry in the warning for one skipped.
pub(super) fn lenient_by_key<K: std::str::FromStr + Ord, V: serde::de::DeserializeOwned>(
    value: serde_json::Value,
    what: &str,
) -> BTreeMap<K, V> {
    let serde_json::Value::Object(entries) = value else {
        return BTreeMap::new();
    };
    entries
        .into_iter()
        .filter_map(
            |(key, entry)| match (key.parse::<K>(), serde_json::from_value(entry)) {
                (Ok(key), Ok(entry)) => Some((key, entry)),
                _ => {
                    tracing::warn!(
                        "watch state: skipped {what} for {key}, which this version cannot read"
                    );
                    None
                }
            },
        )
        .collect()
}

/// Wake-ups read one by one; those this version cannot read are skipped.
pub(super) fn lenient_wakes<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Wake>, D::Error> {
    let serde_json::Value::Array(wakes) = serde_json::Value::deserialize(d)? else {
        return Ok(Vec::new());
    };
    Ok(wakes
        .into_iter()
        .filter_map(|wake| match serde_json::from_value(wake) {
            Ok(wake) => Some(wake),
            Err(err) => {
                tracing::warn!("watch state: skipped a wake-up this version cannot read: {err}");
                None
            }
        })
        .collect())
}

/// The next delay of a doubling back-off: `first`, then twice the `last`, up to `max`.
pub(super) fn next_delay(last: Option<TimeDelta>, first: TimeDelta, max: TimeDelta) -> TimeDelta {
    last.map_or(first, |last| (last * 2).min(max))
}

/// A wake-up message whose send timed out is looked for in the thread this long
/// after the send, since T3 may still be handling the request the timed-out
/// `t3 thread send` made.
pub const SEND_CHECK_AFTER: TimeDelta = TimeDelta::minutes(1);

/// Prefix of the dispatcher's worker-start note.
pub(super) const WORKER_NOTE_PREFIX: &str = "note: the dispatcher started a worker for this task";
/// Prefix when the dispatcher's worker-start note names the worktree branch.
pub(super) const WORKER_NOTE_BRANCH: &str =
    "note: the dispatcher started a worker for this task on branch ";
/// Prefix when the dispatcher's worker-start note has no worktree branch (in-place worker).
pub(super) const WORKER_NOTE_IN_PLACE: &str =
    "note: the dispatcher started a worker for this task: ";
/// Prefix of the Trail Rule note written on a task when a forced daemon shutdown interrupts
/// an in-flight managed ACP run.
pub(super) const FORCED_SHUTDOWN_TRAIL_PREFIX: &str = "trail: forced shutdown interrupted";

/// Prepared worktree spec plus any deterministically detected prior pushed branch/PR work
/// for a resumed worker run.
pub(super) struct PreparedWorkerWorktree {
    pub(super) worktree: crate::t3::NewWorktree,
    pub(super) prior_work: Option<prepack::PriorWorkerWork>,
}

pub(super) fn run_kind_label(kind: RunKind) -> &'static str {
    match kind {
        RunKind::Worker => "worker",
        RunKind::Review => "review",
        RunKind::Verdict => "verdict",
        RunKind::Goal => "goal",
        RunKind::Curate => "curate",
        RunKind::Triage => "triage",
        RunKind::Merge => "merge",
        RunKind::Housekeeping => "housekeeping",
        RunKind::Command => "command",
        RunKind::Interactive => "interactive",
        RunKind::Unknown => "unknown",
    }
}

pub(super) fn run_state_label(state: RunState) -> &'static str {
    match state {
        RunState::Queued => "queued",
        RunState::Leased => "leased",
        RunState::Starting => "starting",
        RunState::Running => "running",
        RunState::WaitingExternal => "waiting_external",
        RunState::Succeeded => "succeeded",
        RunState::Failed => "failed",
        RunState::Preempted => "preempted",
        RunState::Orphaned => "orphaned",
        RunState::Cancelled => "cancelled",
        RunState::Unknown => "unknown",
    }
}

/// What this device's daemon last saved (from `daemon.db`, falling back to legacy
/// `watch.json` when `daemon.db` does not exist yet).
pub fn load_watch_state(home: &Home) -> WatchState {
    let db_path = LocalDb::path_for(home);
    if db_path.exists() {
        return LocalDb::open_path(&db_path)
            .and_then(|db| db.load_watch_state())
            .unwrap_or_default();
    }
    state::load_named(home, STATE_NAME)
}

/// The agent id of a T3 thread.
pub fn thread_agent(thread: &str) -> Result<AgentId> {
    format!("t3:{thread}")
        .parse::<AgentId>()
        .with_context(|| format!("thread id {thread:?} makes no agent id"))
}

/// The board settings that decide whether this device can start its workers.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct HostingConfig {
    pub(super) repos: Vec<String>,
    pub(super) autopilot: bool,
    pub(super) status: BoardStatus,
    pub(super) home_devices: Vec<DeviceName>,
}

impl HostingConfig {
    pub(super) fn of(board: &Board) -> Self {
        Self {
            repos: board.repos.clone(),
            autopilot: board.autopilot,
            status: board.status,
            home_devices: board.home_devices.clone(),
        }
    }
}

/// A failed worker start, retried at `retry_at` unless the board's settings change.
#[derive(Debug, Clone)]
pub(super) struct StartFailure {
    pub(super) config: HostingConfig,
    pub(super) delay: TimeDelta,
    pub(super) retry_at: Timestamp,
}
