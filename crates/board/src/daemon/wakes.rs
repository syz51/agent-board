//! Event-driven wake queueing, flushing, unsure-send verification, owed steps, and sticky wakes.

use super::*;

/// What the daemon knows of an agent with queued wake-ups: read from the server once, then
/// kept current by the agent's `agent_state_changed` events, so a hold needs no polling.
#[derive(Debug, Clone)]
pub(super) struct Seen {
    pub(super) agent: Agent,
    /// When `agent.state` was last read or changed.
    pub(super) since: Timestamp,
    /// The agent stopped running since it was first read: its held wake-ups are due.
    pub(super) idled: bool,
    /// For an ended agent: what T3 said of its thread, asked once per state change.
    pub(super) thread: ThreadCheck,
    /// Until when `WakeAbout::Idle` wake-ups are deferred after the runner reported an active
    /// run (`ThreadInfo::busy`), avoiding polling `t3 thread show` on every flush while leaving
    /// urgent wakes unblocked. Cleared on any `agent_state_changed` event.
    pub(super) idle_busy_until: Option<Timestamp>,
}

/// What T3 said of an ended agent's thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ThreadCheck {
    /// Not asked since the agent's state last changed.
    NotAsked,
    /// T3 can run the thread: it has it, has not archived it, and its folder is there.
    Live,
    /// T3 no longer has the thread, archived it, or its folder is gone, so every run fails.
    Gone,
    /// T3 did not answer: the send is tried, and a failed send asks again.
    NoAnswer,
}

impl Seen {
    /// An ended agent handled by this daemon's runner on this device whose session has not
    /// been asked about yet. T3 closes a Claude session that sits idle (after 30 minutes),
    /// and the session's end marks the agent ended, but the thread lives on and a message
    /// resumes it.
    pub(super) fn needs_thread_check(&self, device: &DeviceName, owns_source: bool) -> bool {
        self.agent.state == AgentState::Ended
            && self.thread == ThreadCheck::NotAsked
            && &self.agent.device == device
            && owns_source
    }
}

/// Whether an agent's wake-ups can be sent now.
pub(super) enum Reach {
    Now,
    /// Running: held until it goes idle or for [`WAKE_HOLD_MAX`].
    Held,
    /// Paused until a usage-limit reset still to come.
    Paused,
    /// A Claude agent while a usage window of the account is full: a turn would stop on
    /// the limit at once, so its wake-ups wait for that window's reset.
    Full,
    /// Not to be woken by this daemon.
    Never(Unreachable),
}

/// Why an agent's wake-ups cannot be sent from this device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Unreachable {
    /// Another device's agent: that device's daemon wakes it.
    Elsewhere,
    /// Not a T3 thread.
    NotT3,
    /// T3 no longer has its thread, archived it, or its folder is gone.
    ThreadGone,
    /// Paused with no reset time: resuming is left to the user.
    NoReset,
}

impl Unreachable {
    /// Expected on a device that is not the agent's: nothing is lost, so nothing is logged.
    pub(super) fn expected(self) -> bool {
        matches!(self, Self::Elsewhere | Self::NotT3)
    }
}

impl std::fmt::Display for Unreachable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Elsewhere => "it runs on another device",
            Self::NotT3 => "it is not a T3 thread",
            Self::ThreadGone => {
                "T3 no longer has its thread, archived it, or the thread's folder is gone"
            }
            Self::NoReset => "it is paused with no reset time",
        })
    }
}

impl Reach {
    /// `full_until` is the reset a full usage window of the Claude account waits for
    /// ([`Daemon::usage_full_until`]).
    pub(super) fn of(
        seen: &Seen,
        device: &DeviceName,
        owns_source: bool,
        full_until: Option<Timestamp>,
        now: Timestamp,
    ) -> Self {
        match Self::alone(seen, device, owns_source, now) {
            // Codex and opencode agents spend other limits; Claude and Antigravity respect
            // the daemon's active usage reading.
            Self::Now | Self::Held
                if full_until.is_some()
                    && matches!(seen.agent.runtime, Runtime::Claude | Runtime::Antigravity) =>
            {
                Self::Full
            }
            reach => reach,
        }
    }

    /// By the agent's own state, whatever the account's usage.
    pub(super) fn alone(
        seen: &Seen,
        device: &DeviceName,
        owns_source: bool,
        now: Timestamp,
    ) -> Self {
        let agent = &seen.agent;
        if &agent.device != device {
            return Self::Never(Unreachable::Elsewhere);
        }
        if !owns_source {
            return Self::Never(Unreachable::NotT3);
        }
        if seen.thread == ThreadCheck::Gone {
            return Self::Never(Unreachable::ThreadGone);
        }
        match agent.state {
            // T3 closes idle sessions, which marks their agents ended; a message resumes
            // the thread unless T3 says it is gone. When T3 did not answer, the send finds out.
            AgentState::Ended => match seen.thread {
                ThreadCheck::Gone => Self::Never(Unreachable::ThreadGone),
                // The session closed while it waited for a usage-limit reset: the limit
                // still holds, and a message before the reset would only stop on it again.
                _ if agent.paused_until.is_some_and(|until| until > now) => Self::Paused,
                ThreadCheck::NotAsked | ThreadCheck::Live | ThreadCheck::NoAnswer => Self::Now,
            },
            AgentState::Paused => match agent.paused_until {
                Some(until) if until > now => Self::Paused,
                Some(_) => Self::Now,
                // Without a reset time, resuming is left to the user.
                None => Self::Never(Unreachable::NoReset),
            },
            AgentState::Running if !seen.idled && now - seen.since < WAKE_HOLD_MAX => Self::Held,
            AgentState::Running | AgentState::Idle => Self::Now,
        }
    }
}

/// A wake-up message ready to send, with the wake-ups it carries.
pub(super) struct Outgoing {
    pub(super) agent: AgentId,
    pub(super) message: String,
    pub(super) mode: SendMode,
    pub(super) wakes: Vec<Wake>,
    /// The queue's back-off before this send, which a failure doubles.
    pub(super) backoff: Option<Backoff>,
    /// The [`wake_digest`] its marker names, when its send was recorded in
    /// [`WatchState::unsure_wakes`] before it ran: it carries something not sent twice yet.
    pub(super) unsure: Option<String>,
}

/// What a check found of a wake-up message whose send timed out.
pub(super) enum Arrival {
    /// The thread has it.
    Found,
    /// Not in the thread, but a run of it is active or queued, which may still take it.
    Waiting,
    /// The thread never got it.
    Missing,
}

/// What a flush does about an agent's timed-out wake-up messages ([`UnsureWakes`]), read
/// before anything changes.
#[derive(Default)]
pub(super) struct Look {
    /// The agent's lines wait for a message not looked for yet.
    pub(super) hold: bool,
    /// What a read of the thread found of the messages due, if it was read.
    pub(super) read: Option<Result<Sorted>>,
    /// The thread's latest messages, when just read: the fresh-session check uses them
    /// instead of reading again.
    pub(super) recent: Option<crate::interactive_host::RecentMessages>,
}

/// The due timed-out messages of an agent, sorted by what a read of its thread found.
pub(super) struct Sorted {
    /// The digests of those the thread has.
    pub(super) arrived: Vec<String>,
    /// Those the thread never got: what they carried is owed again.
    pub(super) missing: Vec<UnsureMessage>,
    /// Whether some are neither, since a run of the thread may still take them.
    pub(super) waiting: bool,
}

/// Sorts `unsure`'s messages due at `now` by `read`, a read of the agent's thread. A thread
/// T3 does not know never got them: the send of their lines finds it gone and passes its
/// answers on.
pub(super) fn sort_unsure(
    unsure: &UnsureWakes,
    read: Option<&crate::interactive_host::RecentMessages>,
    now: Timestamp,
) -> Sorted {
    let mut sorted = Sorted {
        arrived: Vec::new(),
        missing: Vec::new(),
        waiting: false,
    };
    for message in unsure
        .messages
        .iter()
        .filter(|m| now - m.since >= SEND_CHECK_AFTER)
    {
        let marker = wake_marker(&message.digest);
        let arrival = read.map_or(Arrival::Missing, |recent| {
            arrival_in(recent, |user| user.iter().any(|m| m.text.contains(&marker)))
        });
        match arrival {
            Arrival::Found => sorted.arrived.push(message.digest.clone()),
            Arrival::Waiting => sorted.waiting = true,
            _ => sorted.missing.push(message.clone()),
        }
    }
    sorted
}

/// Adds `wake` to `wakes` unless one about the same thing is there; then that one counts as
/// sent twice only when both do, so a new event keeps its own second send.
pub(super) fn add_wake(wakes: &mut Vec<Wake>, wake: Wake) {
    match wakes
        .iter_mut()
        .find(|w| w.board == wake.board && w.about == wake.about)
    {
        Some(queued) => queued.resent &= wake.resent,
        None => wakes.push(wake),
    }
}

/// `queue` with the wake-ups of `missing`, messages the thread never got, added again, each
/// marked [`Wake::resent`].
pub(super) fn requeue_unsure(mut queue: WakeQueue, missing: &[UnsureMessage]) -> WakeQueue {
    for wake in missing.iter().flat_map(|m| &m.wakes) {
        let wake = Wake {
            resent: true,
            ..wake.clone()
        };
        add_wake(&mut queue.wakes, wake);
    }
    queue
}

/// Whether `recent`, a thread's latest messages, holds a message whose send timed out: `has`
/// says whether its user messages, oldest first, include it. Without it, it counts as
/// missing only when T3 has no run of the thread active or queued, which might still take
/// the message.
pub(super) fn arrival_in(
    recent: &crate::interactive_host::RecentMessages,
    has: impl FnOnce(&[crate::interactive_host::UserMessage]) -> bool,
) -> Arrival {
    if has(&recent.user) {
        Arrival::Found
    } else if recent.busy {
        Arrival::Waiting
    } else {
        Arrival::Missing
    }
}

/// How a wake-up send went.
pub(super) enum Sent {
    Delivered,
    /// It ran out of time: T3 may have delivered it, so its wake-up lines
    /// are sent again only when a later check finds the thread lacks it.
    MaybeDelivered(anyhow::Error),
    /// T3 no longer has the thread, it is archived, or its worktree is gone.
    Gone(anyhow::Error),
    Failed(anyhow::Error),
}

/// Per-wake outcome computed during [`Daemon::check`] before [`Daemon::decide`] mutates state.
pub(super) enum WakeCheck {
    /// Checked against the server: `Ok(Some(line))` sends it, `Ok(None)` drops it as stale,
    /// `Err(err)` retries on transient error or drops on non-transient error.
    Checked(Result<Option<String>>),
    /// Kept in the queue while the agent is in its running-agent hold (non-urgent wake
    /// alongside an urgent wake that bypasses the hold).
    Deferred,
    /// Kept in the queue because the runner reported an active run (`ThreadInfo::busy`) for
    /// a `WakeAbout::Idle` wake-up.
    DeferredBusy,
}

/// What a flush learned of one agent's queue, read before anything changes, so a flush
/// cut short leaves the queue as it was.
pub(super) enum Checked {
    /// Not checked before the flush's deadline: left as it was, for the next flush.
    NotReached,
    /// Backing off after a failed lookup: left as it was.
    Waiting,
    /// The lookup failed.
    LookupFailed(anyhow::Error),
    /// Unknown to the server.
    Unknown,
    /// Known; `read` when just read from the server or updated by a runner check. `rechecks`
    /// holds the outcome of each wake-up still fresh, in order, when any wake-up can be
    /// evaluated now and no failed send is backing off.
    Known {
        seen: Box<Seen>,
        read: bool,
        rechecks: Option<Vec<WakeCheck>>,
        /// True when `idle_busy_until` transitioned from `None` to `Some` in this check, so
        /// `decide` writes one Trail Rule hold record at the start of the busy spell.
        record_busy_idle_hold: bool,
    },
}

/// When a wake-up for an agent that waited for the reset `waited_until`
/// ([`Daemon::waited_until`]) is still worth sending: its wake-ups live from the reset on.
pub(super) fn is_fresh(wake: &Wake, waited_until: Option<Timestamp>, now: Timestamp) -> bool {
    let from = waited_until.map_or(wake.queued_at, |until| until.max(wake.queued_at));
    now - from < WAKE_TTL
}

/// Whether a wake-up about `about`, for `from`, goes to the dispatcher when `from` cannot
/// be woken: an answer to `from`'s own ask, and, when no device can wake `from` (`idle`),
/// the notice that `from` is away from its task.
pub(super) fn passed_on(from: &AgentId, about: &WakeAbout, idle: bool) -> bool {
    match about {
        WakeAbout::Answered { asker, .. } => asker == from,
        WakeAbout::Idle { away, .. } => idle && away == from,
        _ => false,
    }
}

/// The usage-limit reset `seen` waits for: a paused agent's, or that of one whose session
/// ended while it waited, which the server keeps.
pub(super) fn paused_until(seen: &Seen) -> Option<Timestamp> {
    match seen.agent.state {
        AgentState::Paused | AgentState::Ended => seen.agent.paused_until,
        _ => None,
    }
}

/// The last line of a wake-up message, before its marker. The lines above it name what
/// changed, and the agent's prompt hook adds the board delta (alerts and changed counts) to
/// the same prompt, so the message asks for no snapshot: that call would cost the agent one
/// more turn for what the prompt already holds.
pub(super) const WAKE_END: &str =
    "Continue from this and the board delta in this prompt, if there is one.";

/// Backs `queue` off after a failure: nothing is sent before the returned delay passes,
/// and after a failed `lookup` the agent is not looked up again before then either.
pub(super) fn back_off(queue: &mut WakeQueue, now: Timestamp, lookup: bool) -> TimeDelta {
    let last = queue
        .backoff
        .as_ref()
        .map(|b| TimeDelta::seconds(b.delay_secs));
    let delay = next_delay(last, WAKE_RETRY_FIRST, WAKE_RETRY_MAX);
    queue.backoff = Some(Backoff {
        delay_secs: delay.num_seconds(),
        retry_at: now + delay,
        lookup,
    });
    delay
}

/// One `idle_doing` notice spell observed in a task's history.
pub(super) struct IdleSpell {
    pub(super) since: Timestamp,
    pub(super) noticed: Timestamp,
    pub(super) count: usize,
}

/// Finds the latest `idle_doing` notice spell for `owner` in `history` after the task last
/// entered `doing` or changed owner (matching `ENTERED_DOING` on the server).
pub(super) fn idle_spell_from_history(history: &[Event], owner: &AgentId) -> Option<IdleSpell> {
    let entered_pos = history.iter().rposition(|ev| {
        matches!(ev.event_type, EventType::TaskClaimed | EventType::TaskTaken)
            || (ev.event_type == EventType::TaskUpdated
                && (ev.payload.get("to").and_then(|v| v.as_str()) == Some("doing")
                    || ev.payload.get("owner").is_some()))
    });
    let slice = match entered_pos {
        Some(pos) => &history[pos + 1..],
        None => history,
    };
    let mut latest: Option<IdleSpell> = None;
    for ev in slice {
        if ev.event_type != EventType::TaskUpdated {
            continue;
        }
        if ev.payload.get("away").and_then(|v| v.as_str()) != Some(owner.as_str()) {
            continue;
        }
        let Some(raw_since) = ev.payload.get("idle_doing") else {
            continue;
        };
        let Ok(since) = serde_json::from_value::<Timestamp>(raw_since.clone()) else {
            continue;
        };
        match &mut latest {
            Some(spell) if spell.since == since => {
                spell.count += 1;
                spell.noticed = spell.noticed.max(ev.at);
            }
            _ => {
                latest = Some(IdleSpell {
                    since,
                    noticed: ev.at,
                    count: 1,
                });
            }
        }
    }
    latest
}

/// The step the dispatcher owes for `wake`, which no device can wake `from` for.
pub(super) fn owed_for(from: &AgentId, wake: &Wake, now: Timestamp) -> Option<Owed> {
    match &wake.about {
        WakeAbout::Answered { ask, asker } => Some(Owed::Answer {
            board: wake.board.clone(),
            ask: *ask,
            asker: asker.clone(),
            check_gone: false,
            noted: false,
            at: now,
        }),
        WakeAbout::Idle {
            task,
            away,
            since,
            noticed,
        } if away == from => Some(Owed::Release {
            board: wake.board.clone(),
            task: task.clone(),
            away: away.clone(),
            since: *since,
            noticed: *noticed,
            noted: false,
            at: now,
        }),
        _ => None,
    }
}

/// Whether `agent` is gone: ended, or unknown to the server.
pub(super) async fn gone(client: &Client, agent: &AgentId) -> Result<bool> {
    match client.agent_info(agent).await {
        Ok(info) => Ok(info.state == AgentState::Ended),
        Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => Ok(true),
        Err(err) => Err(err),
    }
}

/// Names a wake-up message sent at `now` without keeping its text: the first 16 hex digits
/// of a SHA-256 digest of the text and the time, which its [`wake_marker`] carries.
pub fn wake_digest(message: &str, now: Timestamp) -> String {
    use sha2::{Digest as _, Sha256};
    let mut hash = Sha256::new();
    hash.update(message);
    hash.update([0]);
    hash.update(now.to_rfc3339());
    crate::config::hex(&hash.finalize())[..16].to_owned()
}

/// The last line of each wake-up message, naming its [`wake_digest`], so a flush finds the
/// message among a thread's messages after its send timed out.
pub fn wake_marker(digest: &str) -> String {
    format!("(wake-up {digest})")
}

/// Whether a managed worker's task is actively waiting on external input (`Waiting`),
/// explicitly paused with `auto=false`, no open ask, no pending non-cancel sticky wake,
/// and no future usage-limit `paused_until` (`PausedNoOpenAsk`), or not blocked under that
/// worker (`NotBlocked`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum WorkerBlockedWait {
    Waiting,
    PausedNoOpenAsk { reason: String },
    NotBlocked,
}

pub(super) async fn worker_blocked_wait_with(
    client: &Client,
    device: &DeviceName,
    run_id: &RunId,
    task_id: &TaskId,
    agent_id: &AgentId,
    now: Timestamp,
) -> WorkerBlockedWait {
    match client.task(task_id).await {
        Ok(detail)
            if detail.task.status == TaskStatus::Blocked
                && detail.task.owner.as_ref() == Some(agent_id) =>
        {
            let has_open_ask = detail
                .asks
                .iter()
                .any(|a| a.status == board_proto::AskStatus::Open);
            if detail.task.auto || has_open_ask {
                return WorkerBlockedWait::Waiting;
            }
            // Match server `sweep_paused_waiting_worker_runs` guards before cancelling:
            // 1. Preserve runs with an undelivered, unexpired non-cancel sticky wake
            //    (e.g. answered ask or steer message waiting for `poll_sticky_wakes`,
            //    which runs later in `reconcile_pull`). Fail safe to `Waiting` on lookup
            //    error so transient errors never drop an incoming wake.
            match client.list_device_wakes(device).await {
                Ok(wakes) => {
                    let has_pending_wake = wakes.iter().any(|w| {
                        w.kind != "cancel"
                            && w.delivered_at.is_none()
                            && w.expires_at.is_none_or(|exp| exp > now)
                            && (w.run_id.as_ref() == Some(run_id)
                                || w.agent_id.as_ref() == Some(agent_id))
                    });
                    if has_pending_wake {
                        return WorkerBlockedWait::Waiting;
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        "checking pending sticky wakes for paused worker {run_id} ({agent_id}) on {task_id}: {err:#}; keeping run waiting"
                    );
                    return WorkerBlockedWait::Waiting;
                }
            }
            // 2. Preserve runs whose agent is waiting on a future usage-limit reset
            //    (`paused_until > now`), failing safe to `Waiting` on lookup error.
            match client.agent_info(agent_id).await {
                Ok(info) => {
                    if matches!(info.state, AgentState::Paused | AgentState::Ended)
                        && info.paused_until.is_some_and(|until| until > now)
                    {
                        return WorkerBlockedWait::Waiting;
                    }
                }
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {}
                Err(err) => {
                    tracing::warn!(
                        "checking agent pause state for paused worker {run_id} ({agent_id}) on {task_id}: {err:#}; keeping run waiting"
                    );
                    return WorkerBlockedWait::Waiting;
                }
            }
            WorkerBlockedWait::PausedNoOpenAsk {
                reason: format!("task {task_id} is blocked with auto=false and no open ask"),
            }
        }
        _ => WorkerBlockedWait::NotBlocked,
    }
}

pub(super) fn format_sticky_wake_message(wake: &StickyWake) -> String {
    if wake.kind == "answered" {
        let ask_id = wake.payload["ask_id"].as_i64().unwrap_or(0);
        let about = wake.payload["task_id"]
            .as_str()
            .map(|t| format!(" about {t}"))
            .unwrap_or_default();
        let raw_answer = wake.payload["answer"].as_str().unwrap_or_default();
        let answer = serde_json::to_string(raw_answer)
            .unwrap_or_else(|_| format!("{raw_answer:?}"))
            .replace('<', "\\u003c")
            .replace('>', "\\u003e");
        return format!("the user answered ask #{ask_id}{about}: {answer}\n{WAKE_END}");
    }
    if let Some(text) = wake
        .payload
        .get("message")
        .or_else(|| wake.payload.get("text"))
        .and_then(|v| v.as_str())
    {
        return format!("{text}\n{WAKE_END}");
    }
    format!(
        "sticky wake #{} ({}): {}\n{WAKE_END}",
        wake.id, wake.kind, wake.payload
    )
}

/// Delivery target for a sticky wake (`poll_sticky_wakes` / `execute_cancel_wake`).
pub(super) enum StickyWakeTarget {
    Runner {
        runner: Arc<dyn Runner>,
        handle: RunHandle,
        agent_id: AgentId,
    },
    InteractiveHost {
        host: Arc<dyn InteractiveHost>,
        agent_id: AgentId,
    },
}

impl StickyWakeTarget {
    pub(super) fn agent_id(&self) -> &AgentId {
        match self {
            Self::Runner { agent_id, .. } | Self::InteractiveHost { agent_id, .. } => agent_id,
        }
    }
}

impl Daemon {
    /// Polls `GET /v1/devices/{name}/wakes`, verifies any previously timed-out sticky wakes
    /// in `daemon.db`'s `unsure_sends` (acknowledging ones confirmed delivered, allowing at
    /// most one resend for ones confirmed missing), delivers new pending sticky wakes via
    /// [`Runner::send`] or an attached non-runner [`InteractiveHost::send`] (persisting
    /// `unsure_sends` BEFORE sending), and acknowledges delivered wakes via
    /// `POST /v1/wakes/{id}/ack`.
    pub async fn poll_sticky_wakes(&mut self, now: Timestamp) -> Result<usize> {
        if self.wakes_unsupported {
            return Ok(0);
        }
        if self.prune_expired_unsure_wakes(now, true) > 0 {
            let _ = self.save_at(now);
        }
        let mut delivered = self.verify_unsure_sticky_wakes(now).await;
        let wakes = match self.client().list_device_wakes(&self.ctx.device).await {
            Ok(wakes) => wakes,
            Err(err) if is_heartbeat_unsupported(&err) => {
                self.wakes_unsupported = true;
                return Ok(delivered);
            }
            Err(err) => return Err(err.context("listing device sticky wakes")),
        };
        for wake in wakes {
            if wake.kind == "cancel" {
                if self.execute_cancel_wake(&wake, now).await {
                    delivered += 1;
                }
                continue;
            }
            if self.is_sticky_wake_unsure(wake.id) || self.sticky_exhausted.contains(&wake.id) {
                continue;
            }
            let Some(target) = self.resolve_sticky_wake_target(&wake) else {
                tracing::debug!(
                    "sticky wake #{} ({}) has no live local runner or interactive host target; leaving pending",
                    wake.id,
                    wake.kind
                );
                continue;
            };
            let agent_id = target.agent_id().clone();
            let base_msg = format_sticky_wake_message(&wake);
            let digest = wake_digest(&base_msg, now);
            let marked_msg = format!("{base_msg}\n{}", wake_marker(&digest));
            let board_slug: BoardSlug = wake
                .payload
                .get("board")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse().ok())
                .or_else(|| {
                    wake.run_id
                        .as_ref()
                        .and_then(|id| self.state.managed_runs.get(id))
                        .map(|r| r.board.clone())
                })
                .unwrap_or_else(|| self.ctx.config.feedback_board());

            let is_resend = self.sticky_resent.contains(&wake.id);
            let wake_record = Wake {
                board: board_slug,
                about: WakeAbout::Sticky {
                    wake_id: wake.id,
                    wake_kind: wake.kind.clone(),
                },
                queued_at: now,
                forwarded: false,
                resent: is_resend,
            };
            // Write-before-send: durably record digest in daemon.db's `unsure_sends` BEFORE
            // calling `Runner::send` / `InteractiveHost::send` so a crash mid-send leaves a
            // durable trail.
            let unsure_msg = UnsureMessage {
                digest: digest.clone(),
                wakes: vec![wake_record],
                since: now,
            };
            let (read_after, failed_delay_secs) = {
                let entry = self.state.unsure_wakes.entry(agent_id.clone()).or_default();
                entry.messages.push(unsure_msg.clone());
                (entry.read_after, entry.failed_delay_secs)
            };
            if let Err(err) =
                self.db
                    .upsert_unsure_send(&agent_id, &unsure_msg, read_after, failed_delay_secs)
            {
                self.remove_unsure_digest(&agent_id, &digest);
                tracing::warn!(
                    "sticky wake #{}: persisting unsure_sends before send failed: {err:#}",
                    wake.id
                );
                continue;
            }

            let mode = sticky_wake_send_mode(&wake.kind);
            let send_outcome = match target {
                StickyWakeTarget::Runner { runner, handle, .. } => {
                    let steer = SteerMessage::new(marked_msg)
                        .with_digest(digest.clone())
                        .with_mode(mode);
                    tokio::time::timeout(WAKE_SEND_TIMEOUT, runner.send(&handle, &steer)).await
                }
                StickyWakeTarget::InteractiveHost { host, .. } => {
                    tokio::time::timeout(
                        WAKE_SEND_TIMEOUT,
                        host.send(agent_id.native(), &marked_msg, mode),
                    )
                    .await
                }
            };
            match send_outcome {
                Ok(Ok(())) => {
                    self.invalidate_interactive_running_cache();
                    self.remove_unsure_digest(&agent_id, &digest);
                    self.sticky_resent.remove(&wake.id);
                    let _ = self.db.delete_unsure_send(&agent_id, &digest);
                    if let Err(err) = self.client().ack_wake(wake.id).await {
                        tracing::warn!("acking delivered sticky wake #{}: {err:#}", wake.id);
                    } else {
                        delivered += 1;
                    }
                }
                Ok(Err(err)) if err.downcast_ref::<TimedOut>().is_some() => {
                    if is_resend {
                        self.sticky_exhausted.insert(wake.id);
                    }
                    tracing::warn!(
                        "sticky wake #{} to {agent_id} timed out ({err:#}); kept in unsure_sends without ack",
                        wake.id
                    );
                }
                Err(_) => {
                    if is_resend {
                        self.sticky_exhausted.insert(wake.id);
                    }
                    tracing::warn!(
                        "sticky wake #{} to {agent_id} timed out after {}s; kept in unsure_sends without ack",
                        wake.id,
                        WAKE_SEND_TIMEOUT.as_secs()
                    );
                }
                Ok(Err(err)) => {
                    self.remove_unsure_digest(&agent_id, &digest);
                    let _ = self.db.delete_unsure_send(&agent_id, &digest);
                    self.record_drop(
                        "sticky_wake_send_failed",
                        None,
                        None,
                        Some(&agent_id),
                        &format!("delivering sticky wake #{} failed: {err:#}", wake.id),
                        serde_json::to_value(&wake).unwrap_or_default(),
                        now,
                    );
                    tracing::warn!("delivering sticky wake #{} to {agent_id}: {err:#}", wake.id);
                }
            }
        }
        Ok(delivered)
    }

    pub(super) async fn worker_blocked_wait(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
        agent_id: &AgentId,
        now: Timestamp,
    ) -> WorkerBlockedWait {
        worker_blocked_wait_with(
            self.client(),
            &self.ctx.device,
            run_id,
            task_id,
            agent_id,
            now,
        )
        .await
    }

    pub(super) fn is_sticky_wake_unsure(&self, wake_id: i64) -> bool {
        self.state.unsure_wakes.values().any(|u| {
            u.messages.iter().any(|m| {
                m.wakes.iter().any(
                    |w| matches!(w.about, WakeAbout::Sticky { wake_id: id, .. } if id == wake_id),
                )
            })
        })
    }

    /// Checks previously timed-out `WakeAbout::Sticky` entries in `state.unsure_wakes` once
    /// `SEND_CHECK_AFTER` has elapsed, using each agent's actual runner:
    /// - confirmed delivered -> calls `POST /v1/wakes/{id}/ack` and removes from `unsure_wakes`;
    /// - confirmed missing -> removes from `unsure_wakes` and marks for at most one resend;
    ///   if already resent once, records a Trail Rule drop and adds to `sticky_exhausted`.
    pub(super) async fn verify_unsure_sticky_wakes(&mut self, now: Timestamp) -> usize {
        let sticky_agents: Vec<AgentId> = self
            .state
            .unsure_wakes
            .iter()
            .filter(|(_, u)| {
                u.read_due(now)
                    && u.messages.iter().any(|m| {
                        m.wakes
                            .iter()
                            .any(|w| matches!(w.about, WakeAbout::Sticky { .. }))
                    })
            })
            .map(|(a, _)| a.clone())
            .collect();
        let mut acked = 0usize;
        for agent in sticky_agents {
            let Some(unsure_snapshot) = self.state.unsure_wakes.get(&agent).cloned() else {
                continue;
            };
            let sticky_only = UnsureWakes {
                messages: unsure_snapshot
                    .messages
                    .into_iter()
                    .filter(|m| {
                        m.wakes
                            .iter()
                            .any(|w| matches!(w.about, WakeAbout::Sticky { .. }))
                    })
                    .collect(),
                read_after: unsure_snapshot.read_after,
                failed_delay_secs: unsure_snapshot.failed_delay_secs,
            };
            if sticky_only.messages.is_empty() {
                continue;
            }
            match self.read_messages(&agent).await {
                Ok(recent) => {
                    let sorted = sort_unsure(&sticky_only, recent.as_ref(), now);
                    let mut to_ack = Vec::new();
                    let mut exhausted = Vec::new();
                    if let Some(unsure) = self.state.unsure_wakes.get_mut(&agent) {
                        unsure.failed_delay_secs = None;
                        unsure.read_after = sorted.waiting.then(|| now + SEND_CHECK_AFTER);
                        for msg in &unsure.messages {
                            if sorted.arrived.contains(&msg.digest) {
                                for w in &msg.wakes {
                                    if let WakeAbout::Sticky { wake_id, .. } = w.about {
                                        to_ack.push(wake_id);
                                    }
                                }
                            } else if sorted.missing.iter().any(|x| x.digest == msg.digest) {
                                for w in &msg.wakes {
                                    if let WakeAbout::Sticky { wake_id, .. } = w.about {
                                        if w.resent {
                                            exhausted.push((wake_id, msg.clone()));
                                        } else {
                                            self.sticky_resent.insert(wake_id);
                                        }
                                    }
                                }
                            }
                        }
                        unsure.messages.retain(|m| {
                            !sorted.arrived.contains(&m.digest)
                                && !sorted.missing.iter().any(|x| x.digest == m.digest)
                        });
                        if unsure.messages.is_empty() {
                            self.state.unsure_wakes.remove(&agent);
                        }
                    }
                    for wake_id in to_ack {
                        self.sticky_resent.remove(&wake_id);
                        self.sticky_exhausted.remove(&wake_id);
                        if let Err(err) = self.client().ack_wake(wake_id).await {
                            tracing::warn!(
                                "acking confirmed timed-out sticky wake #{wake_id}: {err:#}"
                            );
                        } else {
                            acked += 1;
                        }
                    }
                    for (wake_id, msg) in exhausted {
                        self.sticky_exhausted.insert(wake_id);
                        self.sticky_resent.remove(&wake_id);
                        self.record_drop(
                            "sticky_wake_resend_missing",
                            msg.wakes.first().map(|w| &w.board),
                            None,
                            Some(&agent),
                            &format!(
                                "sticky wake #{wake_id} timed out and was missing after retry; not resending again"
                            ),
                            serde_json::to_value(&msg).unwrap_or_default(),
                            now,
                        );
                    }
                    let _ = self.db.replace_unsure_sends_for_agent(
                        &agent,
                        self.state.unsure_wakes.get(&agent),
                    );
                }
                Err(err) => {
                    if let Some(unsure) = self.state.unsure_wakes.get_mut(&agent) {
                        let last = unsure.failed_delay_secs.map(TimeDelta::seconds);
                        let delay = next_delay(last, WAKE_RETRY_FIRST, WAKE_RETRY_MAX);
                        tracing::warn!(
                            "verifying timed-out sticky wake for {agent}: {err:#}; trying again in {}s",
                            delay.num_seconds()
                        );
                        unsure.failed_delay_secs = Some(delay.num_seconds());
                        unsure.read_after = Some(now + delay);
                    }
                }
            }
        }
        acked
    }

    pub(super) fn resolve_sticky_wake_target(&self, wake: &StickyWake) -> Option<StickyWakeTarget> {
        let managed = wake
            .run_id
            .as_ref()
            .and_then(|id| self.state.managed_runs.get(id))
            .or_else(|| {
                wake.agent_id.as_ref().and_then(|aid| {
                    self.state
                        .managed_runs
                        .values()
                        .find(|r| r.agent_id.as_ref() == Some(aid))
                })
            });
        if let Some(run) = managed
            && let Some(native_id) = &run.native_id
            && let Ok(runner) = self.runners.resolve(Some(&run.runner))
        {
            let mut handle = RunHandle::new(&run.runner, native_id);
            if let Some(wd) = &run.worktree_path {
                handle = handle.with_workdir(wd);
            }
            let agent_id = run
                .agent_id
                .clone()
                .or_else(|| wake.agent_id.clone())
                .or_else(|| handle.resolve_agent_id().ok())?;
            handle = handle.with_agent_id(agent_id.clone());
            return Some(StickyWakeTarget::Runner {
                runner,
                handle,
                agent_id,
            });
        }
        let agent_id = wake.agent_id.clone()?;
        if let Some(host) = self
            .interactive_host_for_source(agent_id.source())
            .filter(|h| self.runner.kind() != h.kind())
        {
            return Some(StickyWakeTarget::InteractiveHost {
                host: Arc::clone(host),
                agent_id,
            });
        }
        let runner_kind = if let Some(host) = self.interactive_host_for_source(agent_id.source()) {
            host.kind()
        } else {
            match agent_id.source() {
                AgentSource::T3 => "t3",
                AgentSource::Orca => "orca",
                AgentSource::Antigravity => "acp",
                _ => self.runner.kind(),
            }
        };
        let runner = self
            .runners
            .resolve(Some(runner_kind))
            .or_else(|_| self.runners.resolve(None))
            .ok()?;
        let handle =
            RunHandle::new(runner.kind(), agent_id.native()).with_agent_id(agent_id.clone());
        Some(StickyWakeTarget::Runner {
            runner,
            handle,
            agent_id,
        })
    }

    pub(super) fn remove_unsure_digest(&mut self, agent: &AgentId, digest: &str) {
        if let Some(unsure) = self.state.unsure_wakes.get_mut(agent) {
            unsure.messages.retain(|m| m.digest != digest);
            if unsure.messages.is_empty() {
                self.state.unsure_wakes.remove(agent);
            }
        }
    }

    /// Executes a `kind = "cancel"` sticky wake: flushes final events, calls
    /// [`Runner::cancel`] (or [`InteractiveHost::interrupt`] when targeting an attached
    /// non-runner interactive host that supports interrupts, else records a Trail Rule
    /// `sticky_cancel_unsupported` drop and acks), transitions the server `Run` to
    /// [`RunState::Cancelled`], cleans up `resource_ledger` and worktree, enqueues transcript
    /// archival, and acknowledges the wake.
    pub(super) async fn execute_cancel_wake(&mut self, wake: &StickyWake, now: Timestamp) -> bool {
        let reason = wake
            .payload
            .get("reason")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("cancelled");
        let run_id = wake.run_id.clone();
        let managed = run_id
            .as_ref()
            .and_then(|id| self.state.managed_runs.get(id).cloned());
        if let Some(ref rid) = run_id {
            let _ = self.flush_run_events_for(rid, now).await;
        }
        let target = self.resolve_sticky_wake_target(wake);
        if let Some(ref target) = target {
            let agent_id = target.agent_id();
            let cancel_outcome = match target {
                StickyWakeTarget::Runner { runner, handle, .. } => {
                    tokio::time::timeout(WAKE_SEND_TIMEOUT, runner.cancel(handle, reason)).await
                }
                StickyWakeTarget::InteractiveHost { host, agent_id } => {
                    let handle = RunHandle::new(host.kind(), agent_id.native())
                        .with_agent_id(agent_id.clone());
                    if host.capabilities().supports_interrupt {
                        match crate::runner::record_cancel_trail(
                            &self.ctx.home,
                            now,
                            host.kind(),
                            &handle,
                            reason,
                            "interrupted",
                            true,
                        ) {
                            Ok(_) => {
                                tokio::time::timeout(
                                    WAKE_SEND_TIMEOUT,
                                    host.interrupt(agent_id.native()),
                                )
                                .await
                            }
                            Err(err) => Ok(Err(err)),
                        }
                    } else {
                        let trail_path = crate::runner::record_cancel_trail(
                            &self.ctx.home,
                            now,
                            host.kind(),
                            &handle,
                            reason,
                            "unsupported",
                            false,
                        )
                        .unwrap_or_else(|_| self.ctx.home.state_dir().join("runner-cancels.jsonl"));
                        Ok(Err(CancelUnsupported {
                            runner: host.kind().to_owned(),
                            native_id: agent_id.native().to_owned(),
                            reason: reason.to_owned(),
                            trail_path,
                        }
                        .into()))
                    }
                }
            };
            self.invalidate_interactive_running_cache();
            match cancel_outcome {
                Ok(Ok(())) => {}
                Ok(Err(err)) if err.downcast_ref::<CancelUnsupported>().is_some() => {
                    tracing::warn!(
                        "sticky cancel wake #{} on {agent_id} unsupported by runner: {err:#}; keeping run live until session exits",
                        wake.id
                    );
                    let drop_board = managed.as_ref().map(|r| r.board.clone()).or_else(|| {
                        wake.payload
                            .get("board")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse().ok())
                    });
                    let drop_task =
                        managed
                            .as_ref()
                            .and_then(|r| r.task_id.clone())
                            .or_else(|| {
                                wake.payload
                                    .get("task_id")
                                    .and_then(|v| v.as_str())
                                    .and_then(|s| s.parse().ok())
                            });
                    self.record_drop(
                        "sticky_cancel_unsupported",
                        drop_board.as_ref(),
                        drop_task.as_ref(),
                        Some(agent_id),
                        &format!(
                            "runner cannot cancel live session for wake #{}: {err:#}",
                            wake.id
                        ),
                        serde_json::to_value(wake).unwrap_or_default(),
                        now,
                    );
                    // Acknowledge the wake so it does not loop, while keeping the server Run,
                    // conflict_locks, managed_runs, and resource_ledger live until the session
                    // actually terminates (preventing duplicate concurrent workers).
                    if let Err(ack_err) = self.client().ack_wake(wake.id).await {
                        tracing::warn!("acking unsupported cancel wake #{}: {ack_err:#}", wake.id);
                        return false;
                    }
                    return true;
                }
                Ok(Err(err)) => {
                    tracing::warn!(
                        "sticky cancel wake #{} on {agent_id} failed: {err:#}; leaving pending for retry",
                        wake.id
                    );
                    return false;
                }
                Err(_) => {
                    tracing::warn!(
                        "sticky cancel wake #{} on {agent_id} timed out after {}s; leaving pending for retry",
                        wake.id,
                        WAKE_SEND_TIMEOUT.as_secs()
                    );
                    return false;
                }
            }
        }
        if let Some(ref rid) = run_id {
            // Flush final cancellation/teardown events emitted by `runner.cancel` before
            // removing the run from `managed_runs`.
            let _ = self.flush_run_events_for(rid, now).await;
            let outcome = match target.as_ref() {
                Some(StickyWakeTarget::Runner { runner, handle, .. }) => runner
                    .collect_token_usage(handle)
                    .await
                    .filter(RunTokenUsage::is_non_zero)
                    .map(|usage| Some(usage.to_outcome_json())),
                Some(StickyWakeTarget::InteractiveHost { host, agent_id }) => host
                    .read_session_token_usage(agent_id.native(), None, None)
                    .await
                    .filter(RunTokenUsage::is_non_zero)
                    .map(|usage| Some(usage.to_outcome_json())),
                None => None,
            };
            if let Err(err) = self
                .client()
                .update_run(
                    rid,
                    &UpdateRun {
                        state: Some(RunState::Cancelled),
                        reason: Some(clip_run_reason(reason)),
                        outcome,
                        ..UpdateRun::default()
                    },
                )
                .await
                && !matches!(
                    error_code(&err),
                    Some(ErrorCode::InvalidTransition | ErrorCode::NotFound)
                )
            {
                tracing::warn!(
                    "sticky cancel wake #{}: patching run {rid} to cancelled failed: {err:#}",
                    wake.id
                );
                return false;
            }
            let _ =
                self.db
                    .update_local_run_state(rid.as_str(), LocalRunState::Cancelled, None, now);
            let _ = self.db.remove_resource(&format!("run:{rid}"));
            self.state.managed_runs.remove(rid);
            self.sync_resource_ledger(now);
            let board = managed.as_ref().map(|r| r.board.clone()).or_else(|| {
                wake.payload
                    .get("board")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
            });
            let _ = self.enqueue_transcript_archive(rid, board, now);
            if let Some(wt_id) = managed.as_ref().and_then(|r| r.worktree_id.as_deref()) {
                self.cleanup_worktree(wt_id, now).await;
            }
            let _ = self
                .db
                .save_kv_json("managed_runs", &self.state.managed_runs, now);
        }
        if let Err(err) = self.client().ack_wake(wake.id).await {
            tracing::warn!("acking executed cancel wake #{}: {err:#}", wake.id);
            return false;
        }
        let _ = self.flush_telemetry_outbox(now).await;
        true
    }

    /// `agent`'s recent messages for checking timed-out wake-up deliveries, read within
    /// [`Timing::thread_check`]; `None` when the runner/host no longer knows the run/session.
    pub(super) async fn read_messages(
        &self,
        agent: &AgentId,
    ) -> Result<Option<crate::interactive_host::RecentMessages>> {
        let (runner, handle) = self.resolve_runner_for_agent(agent);
        if let Some(host) = self
            .interactive_host_for_source(agent.source())
            .or_else(|| self.interactive_host_for_kind(runner.kind()))
        {
            return tokio::time::timeout(
                self.timing.thread_check,
                host.recent_messages(&handle.native_id),
            )
            .await
            .unwrap_or_else(|_| {
                Err(TimedOut(format!(
                    "{} recent_messages {}",
                    host.kind(),
                    handle.native_id
                ))
                .into())
            });
        }
        let check = async {
            let status = runner.status(&handle).await?;
            if status.state == RunnerState::Gone && !status.runnable {
                return Ok(None);
            }
            let events = runner.poll_events(&handle, 0).await?;
            let user = events
                .into_iter()
                .filter(|ev| ev.kind == RunEventKind::Message)
                .map(|ev| {
                    let text = match ev.metadata.get("wake_digest") {
                        Some(digest) => format!("{}\n{}", ev.summary, wake_marker(digest)),
                        None => ev.summary,
                    };
                    crate::interactive_host::UserMessage {
                        text,
                        run: ev.metadata.get("run_id").cloned(),
                    }
                })
                .collect();
            Ok(Some(crate::interactive_host::RecentMessages {
                busy: status.busy,
                user,
            }))
        };
        tokio::time::timeout(self.timing.thread_check, check)
            .await
            .unwrap_or_else(|_| {
                Err(TimedOut(format!(
                    "{} poll_events {}",
                    runner.kind(),
                    handle.native_id
                ))
                .into())
            })
    }

    /// What a flush does about `agent`'s timed-out wake-up messages, if any, read without
    /// changing anything: whether its lines wait, and, when a message is due, what a read
    /// of its thread finds of each. `reads` limits how many threads a flush reads at once.
    pub(super) async fn look_for_unsure(
        &self,
        agent: &AgentId,
        unsure: Option<&UnsureWakes>,
        now: Timestamp,
        reads: &tokio::sync::Semaphore,
    ) -> Look {
        let Some(unsure) = unsure else {
            return Look::default();
        };
        let mut look = Look {
            hold: unsure.holds(now),
            ..Look::default()
        };
        if unsure.read_due(now) {
            let _permit = reads.acquire().await;
            look.read = Some(match self.read_messages(agent).await {
                Ok(recent) => {
                    let sorted = sort_unsure(unsure, recent.as_ref(), now);
                    look.recent = recent;
                    Ok(sorted)
                }
                Err(err) => Err(err),
            });
        }
        look
    }

    /// Records what [`Self::look_for_unsure`] found of `agent`'s timed-out wake-up messages:
    /// those found are settled; the wake-ups of those missing are already in the queue the
    /// flush checked ([`requeue_unsure`]). A failed read backs off.
    pub(super) fn settle_look(
        &mut self,
        agent: &AgentId,
        read: Option<Result<Sorted>>,
        now: Timestamp,
    ) {
        let Some(read) = read else {
            return;
        };
        let Some(unsure) = self.state.unsure_wakes.get_mut(agent) else {
            return;
        };
        let sorted = match read {
            Ok(sorted) => sorted,
            Err(err) => {
                let last = unsure.failed_delay_secs.map(TimeDelta::seconds);
                let delay = next_delay(last, WAKE_RETRY_FIRST, WAKE_RETRY_MAX);
                tracing::warn!(
                    "waking {agent}: looking for timed-out messages: {err:#}; trying again in \
                     {}s",
                    delay.num_seconds()
                );
                unsure.failed_delay_secs = Some(delay.num_seconds());
                unsure.read_after = Some(now + delay);
                return;
            }
        };
        unsure.failed_delay_secs = None;
        // A run that may still take a message is not asked about on every flush.
        unsure.read_after = sorted.waiting.then(|| now + SEND_CHECK_AFTER);
        unsure.messages.retain(|m| {
            !sorted.arrived.contains(&m.digest)
                && !sorted.missing.iter().any(|x| x.digest == m.digest)
        });
        if unsure.messages.is_empty() {
            self.state.unsure_wakes.remove(agent);
        }
        if !sorted.arrived.is_empty() {
            tracing::info!(
                "woke {agent}: {} timed-out messages reached the thread",
                sorted.arrived.len()
            );
        }
        for _ in sorted.missing {
            tracing::warn!(
                "waking {agent}: a send timed out and the thread never got the message; what \
                 it carried is sent again"
            );
        }
    }

    /// Adds `step` unless the same one is owed already; true when added.
    pub(super) fn owe(&mut self, step: Owed) -> bool {
        if self.state.owed.iter().any(|o| o.same(&step)) {
            return false;
        }
        self.state.owed.push(step);
        true
    }

    /// Scans `doing` tasks on a dispatched board for away owners whose repeat (or late first)
    /// `idle_doing` notice was never observed over SSE — for example, notices sent before the
    /// dispatcher ran, a late first notice at twice `doing_idle_secs` with no separate repeat,
    /// or an owner on another device — and owes [`Owed::Release`] for each qualifying task.
    /// Returns true when at least one new release was owed.
    pub(super) async fn scan_away_doing(
        &mut self,
        slug: &BoardSlug,
        dispatcher: &AgentId,
        doing: &[Task],
        now: Timestamp,
    ) -> bool {
        let mut owed_any = false;
        for task in doing {
            if task.status != TaskStatus::Doing {
                continue;
            }
            let Some(owner) = task.owner.as_ref() else {
                continue;
            };
            if owner == dispatcher {
                continue;
            }
            if self
                .state
                .owed
                .iter()
                .any(|o| matches!(o, Owed::Release { task: t, .. } if t == &task.id))
            {
                continue;
            }
            let detail = match self.client().task(&task.id).await {
                Ok(detail) => detail,
                Err(_) => continue,
            };
            let Some(spell) = idle_spell_from_history(&detail.history, owner) else {
                continue;
            };
            let info = match self.client().agent_info(owner).await {
                Ok(info) => Some(info),
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => None,
                Err(err) => {
                    tracing::warn!("scanning away owner {owner} of {}: {err:#}", task.id);
                    continue;
                }
            };
            let late_first = spell.noticed - spell.since >= DOING_IDLE_TWICE;
            let qualifies = match &info {
                Some(info) => {
                    let waits_for_reset =
                        matches!(info.state, AgentState::Paused | AgentState::Ended)
                            && info.paused_until.is_some_and(|p| p > now);
                    let back = info.state != AgentState::Ended && info.last_seen > spell.noticed;
                    if waits_for_reset || back {
                        false
                    } else {
                        let local_thread_gone = if info.device == self.ctx.device
                            && self.owns_agent_source(owner.source())
                        {
                            matches!(
                                self.agent_thread_status(owner, None).await,
                                Ok(status) if !status.runnable
                            )
                        } else {
                            false
                        };
                        if local_thread_gone {
                            true
                        } else if info.last_seen > spell.noticed {
                            // `detail.history` omits `agent_state_changed`, so even an ended owner
                            // seen after `spell.noticed` (e.g. resumed and later ended) must not
                            // be released from a potentially stale history spell unless its local
                            // thread is gone.
                            false
                        } else {
                            spell.count >= 2 || late_first
                        }
                    }
                }
                None => spell.count >= 2 || late_first,
            };
            if !qualifies {
                continue;
            }
            self.state.idle_notices.remove(&task.id);
            if self.owe(Owed::Release {
                board: slug.clone(),
                task: task.id.clone(),
                away: owner.clone(),
                since: spell.since,
                noticed: spell.noticed,
                noted: false,
                at: now,
            }) {
                owed_any = true;
            }
        }
        owed_any
    }

    /// Does the steps owed on `slug` as its dispatch agent `agent`. A step that waits, or
    /// fails on a transient error, is tried again on the next reconcile, until [`WAKE_TTL`]
    /// after it was owed. Each step stays in the state until it is done, so a reconcile cut
    /// short loses none. Returns the tasks opened during this pass.
    pub(super) async fn pay_owed(
        &mut self,
        slug: &BoardSlug,
        agent: &AgentId,
        now: Timestamp,
    ) -> BTreeSet<TaskId> {
        let mut opened = BTreeSet::new();
        let steps: Vec<Owed> = (self.state.owed.iter())
            .filter(|s| s.board() == slug)
            .cloned()
            .collect();
        for mut step in steps {
            let keep = if now - step.at() >= WAKE_TTL {
                tracing::warn!("dispatcher of {slug}: {step:?} was not done in time; dropped");
                self.record_drop(
                    "owed_expired",
                    Some(slug),
                    match &step {
                        Owed::Release { task, .. } => Some(task),
                        Owed::Answer { .. } => None,
                    },
                    Some(agent),
                    &format!(
                        "owed step exceeded WAKE_TTL ({}s) before completion",
                        WAKE_TTL.num_seconds()
                    ),
                    serde_json::to_value(&step).unwrap_or_default(),
                    now,
                );
                false
            } else {
                match self.pay(&mut step, agent, now).await {
                    Ok(Paid::Opened(task)) => {
                        opened.insert(task.clone());
                        // It starts again at once, with a new worker.
                        if let Some(worker) = self.state.workers.remove(&task) {
                            if let Some(run_id) = worker.run_id.as_deref() {
                                let _ = self.db.update_local_run_state(
                                    run_id,
                                    LocalRunState::Finished,
                                    None,
                                    now,
                                );
                            } else {
                                let _ = self.db.finish_local_runs_for_task(
                                    "worker",
                                    &task,
                                    LocalRunState::Finished,
                                    now,
                                );
                            }
                            self.sync_resource_ledger(now);
                            if let Some(wt_id) = worker.worktree_id.as_deref() {
                                self.cleanup_worktree(wt_id, now).await;
                            }
                        }
                        self.state.worker_skips.remove(&task);
                        self.state.worker_retry.remove(&task);
                        self.state.idle_notices.remove(&task);
                        false
                    }
                    Ok(Paid::Nothing) => false,
                    Ok(Paid::Later) => true,
                    Err(err) if is_transient(&err) => {
                        tracing::warn!("dispatcher of {slug}: {err:#}; trying again");
                        true
                    }
                    Err(err) => {
                        tracing::warn!("dispatcher of {slug}: {err:#}; dropped");
                        self.record_drop(
                            "owed_failed",
                            Some(slug),
                            match &step {
                                Owed::Release { task, .. } => Some(task),
                                Owed::Answer { .. } => None,
                            },
                            Some(agent),
                            &format!("non-transient error paying owed step: {err:#}"),
                            serde_json::to_value(&step).unwrap_or_default(),
                            now,
                        );
                        false
                    }
                }
            };
            let Some(at) = self.state.owed.iter().position(|o| o.same(&step)) else {
                continue;
            };
            if keep {
                self.state.owed[at] = step;
            } else {
                self.state.owed.remove(at);
            }
            let _ = self.db.save_kv_json("owed", &self.state.owed, now);
        }
        opened
    }

    /// Persists an updated `step` in `self.state.owed` and `daemon.db` before taking the next
    /// action so a crash between noting and releasing never duplicates the board note.
    pub(super) fn persist_owed_step(&mut self, step: &Owed, now: Timestamp) {
        if let Some(at) = self.state.owed.iter().position(|o| o.same(step)) {
            self.state.owed[at] = step.clone();
            if let Err(err) = self.db.save_kv_json("owed", &self.state.owed, now) {
                tracing::warn!("persisting owed step before release: {err:#}");
            }
        }
    }

    /// Does one owed step, as of `now`.
    pub(super) async fn pay(
        &mut self,
        step: &mut Owed,
        agent: &AgentId,
        now: Timestamp,
    ) -> Result<Paid> {
        let client = self.client().with_agent(Some(agent.clone()));
        match step {
            Owed::Answer {
                ask,
                asker,
                check_gone,
                noted,
                ..
            } => {
                let ask_id = *ask;
                let asker_id = asker.clone();
                let check_gone_flag = *check_gone;
                let already_noted = *noted;
                let found = client
                    .ask(ask_id)
                    .await
                    .with_context(|| format!("reading ask #{ask_id}"))?;
                let (Some(task), Some(answer)) = (found.task, found.answer) else {
                    return Ok(Paid::Nothing);
                };
                // An asker still present may read the answer, or end without it.
                if check_gone_flag && !gone(&client, &asker_id).await? {
                    return Ok(Paid::Later);
                }
                let detail = match client.task(&task).await {
                    Ok(detail) => detail,
                    Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                        return Ok(Paid::Nothing);
                    }
                    Err(err) => return Err(err),
                };
                let current = &detail.task;
                if asker_id.source() == AgentSource::Dispatch {
                    let mut was_noted = already_noted;
                    let result = judges::handle_dispatch_ask_answer(
                        &client,
                        agent,
                        current,
                        ask_id,
                        &asker_id,
                        &answer,
                        &mut was_noted,
                    )
                    .await;
                    if was_noted && !already_noted {
                        *noted = true;
                        self.persist_owed_step(step, now);
                    }
                    return match result? {
                        judges::DispatchAskOutcome::Reopened => Ok(Paid::Opened(task)),
                        judges::DispatchAskOutcome::ResumedReview
                        | judges::DispatchAskOutcome::Noop(_) => Ok(Paid::Nothing),
                    };
                }
                if current.status == TaskStatus::Blocked {
                    if (!current.auto && current.owner.is_some())
                        || detail
                            .asks
                            .iter()
                            .any(|a| a.status == board_proto::AskStatus::Open)
                    {
                        return Ok(Paid::Nothing);
                    }
                    if crate::deterministic_runner::blocked_from_review(&detail)
                        && current.owner.as_ref() != Some(&asker_id)
                    {
                        let mut was_noted = already_noted;
                        let result =
                            crate::deterministic_runner::resume_review_after_gone_judge_ask(
                                &client,
                                agent,
                                &detail,
                                ask_id,
                                &asker_id,
                                &answer,
                                &mut was_noted,
                            )
                            .await;
                        if was_noted && !already_noted {
                            *noted = true;
                            self.persist_owed_step(step, now);
                        }
                        return match result? {
                            judges::DispatchAskOutcome::Reopened => Ok(Paid::Opened(task)),
                            judges::DispatchAskOutcome::ResumedReview
                            | judges::DispatchAskOutcome::Noop(_) => Ok(Paid::Nothing),
                        };
                    }
                }
                if !already_noted {
                    let text = clip_note(format!(
                        "decision: the user answered ask #{ask_id} from {asker_id}, which cannot be woken: {answer}"
                    ));
                    add_note(&client, &task, agent, NoteKind::Decision, text).await?;
                    *noted = true;
                    self.persist_owed_step(step, now);
                }
                let held = matches!(
                    current.status,
                    TaskStatus::Doing | TaskStatus::Blocked | TaskStatus::Review
                ) && current.owner.as_ref().is_none_or(|o| o == &asker_id);
                if !held {
                    return Ok(Paid::Nothing);
                }
                reopen_held_task(&client, agent, current)
                    .await
                    .with_context(|| format!("setting {task} open after ask #{ask_id}"))?;
                tracing::info!("{task}: ask #{ask_id} answered for gone {asker_id}; set open");
                Ok(Paid::Opened(task))
            }
            Owed::Release {
                task,
                away,
                since,
                noticed,
                noted,
                ..
            } => {
                let task_id = task.clone();
                let away_id = away.clone();
                let since_at = *since;
                let noticed_at = *noticed;
                let already_noted = *noted;
                // The repeat notice also wakes the owner: it may still come back.
                if now - noticed_at < RELEASE_GRACE {
                    return Ok(Paid::Later);
                }
                let current = match client.task(&task_id).await {
                    Ok(detail) => detail.task,
                    Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                        return Ok(Paid::Nothing);
                    }
                    Err(err) => return Err(err),
                };
                if current.status != TaskStatus::Doing || current.owner.as_ref() != Some(&away_id) {
                    return Ok(Paid::Nothing);
                }
                let info = match client.agent_info(&away_id).await {
                    Ok(info) => Some(info),
                    Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => None,
                    Err(err) => return Err(err),
                };
                if let Some(info) = &info {
                    let back = info.state != AgentState::Ended && info.last_seen > noticed_at;
                    let waits_for_reset =
                        matches!(info.state, AgentState::Paused | AgentState::Ended)
                            && info.paused_until.is_some_and(|p| p > now);
                    if back || waits_for_reset {
                        return Ok(Paid::Nothing);
                    }
                }
                if !already_noted {
                    let thread = info
                        .as_ref()
                        .and_then(|i| i.native_ids.get("t3_link"))
                        .map_or_else(|| away_id.to_string(), |link| format!("{away_id} ({link})"));
                    let branch = self
                        .state
                        .workers
                        .get(&task_id)
                        .and_then(|w| w.branch.clone())
                        .or_else(|| info.and_then(|i| i.branch))
                        .map_or_else(|| "none recorded".to_owned(), |b| format!("`{b}`"));
                    let text = clip_note(format!(
                        "note: the owner was away from this task since {} and still was after the \
                         server's repeat notice, or its thread is gone, so the dispatcher set it \
                         open for a new worker. Old thread: {thread}. Branch: {branch}.",
                        since_at.format("%Y-%m-%d %H:%MZ")
                    ));
                    add_note(&client, &task_id, agent, NoteKind::Note, text).await?;
                    *noted = true;
                    self.persist_owed_step(step, now);
                }
                client
                    .task_action(&task_id, "release")
                    .await
                    .with_context(|| format!("setting {task_id} open from away {away_id}"))?;
                tracing::info!("{task_id}: {away_id} away since {since_at}; set open");
                Ok(Paid::Opened(task_id))
            }
        }
    }

    /// Adds `wake` to `agent`'s queue unless the same one is already there.
    pub(super) fn queue(&mut self, agent: AgentId, wake: Wake) {
        add_wake(&mut self.state.wakes.entry(agent).or_default().wakes, wake);
    }

    /// Keeps what is known of an agent with queued wake-ups current: its held wake-ups are
    /// sent on the next flush once it stops running.
    pub(super) fn note_state(&mut self, event: &Event, now: Timestamp) {
        let Ok(agent) = event.actor.parse::<AgentId>() else {
            return;
        };
        let Some(seen) = self.agents.get_mut(&agent) else {
            return;
        };
        let Ok(state) = serde_json::from_value::<AgentState>(event.payload["to"].clone()) else {
            tracing::warn!("event #{}: agent state change without a state", event.seq);
            return;
        };
        seen.agent.state = state;
        seen.agent.paused_until = serde_json::from_value(event.payload["paused_until"].clone())
            .ok()
            .flatten();
        seen.since = now;
        seen.idled |= state != AgentState::Running;
        // Asked again when it next matters: a thread may be archived or resumed meanwhile.
        seen.thread = ThreadCheck::NotAsked;
        seen.idle_busy_until = None;
    }

    /// What one event calls for: a reconcile, and wake-ups by agent, each with the board
    /// it is about. Only reads.
    pub(super) async fn examine(
        &self,
        event: &Event,
    ) -> Result<(bool, Vec<(BoardSlug, AgentId, WakeAbout)>)> {
        let mut wakes = Vec::new();
        // A steer or cancel targeting this device enqueues a sticky wake; reconcile promptly
        // even for runs without a board.
        let targets_this_device = matches!(
            event.event_type,
            EventType::RunSteered | EventType::RunCancelled
        ) && event.payload.get("device").and_then(|v| v.as_str())
            == Some(self.ctx.device.as_str());
        let Some(slug) = &event.board else {
            return Ok((targets_this_device, wakes));
        };
        // On a daemon-dispatch board run here, a task that changes may become ready or free
        // a slot: the reconcile it asks for starts the next worker. In pull mode, any active
        // board's task/run/ask lifecycle change triggers a pull check.
        let pull_active = self.dispatch_claim_supported == Some(true)
            || self.ctx.config.dispatch_mode == DispatchMode::Pull;
        let mut reconcile = targets_this_device
            || ((self.dispatches_here(slug) || pull_active)
                && matches!(
                    event.event_type,
                    EventType::TaskCreated
                        | EventType::TaskReleased
                        | EventType::TaskUpdated
                        | EventType::TaskDone
                ));
        if pull_active
            && (matches!(
                event.event_type,
                EventType::RunOrphaned | EventType::AskAnswered
            ) || (event.event_type == EventType::RunCreated
                && event.payload.get("state").and_then(|v| v.as_str()) == Some("queued")))
        {
            reconcile = true;
        }
        match event.event_type {
            EventType::BoardCreated => return Ok((true, wakes)),
            // A board paused and active again: the reconcile this asks for dispatches it.
            EventType::BoardUpdated if event.payload["status"] == "active" => {
                return Ok((true, wakes));
            }
            // This device's own lease claims and releases change nothing a reconcile would act
            // on, nor does a judge's registration, which each lease holder makes per judge.
            EventType::BoardUpdated => {
                let judges = event.payload["fields"] == serde_json::json!(["judges"]);
                return Ok((!judges && !self.is_own_claim(event), wakes));
            }
            // The server's notice that a task's owner has been away from it: the owner.
            // Whether it is on this device and still away is checked when the wake-up is sent.
            EventType::TaskUpdated if event.payload.get("idle_doing").is_some() => {
                let away = event.payload["away"]
                    .as_str()
                    .and_then(|a| a.parse::<AgentId>().ok());
                let since =
                    serde_json::from_value::<Timestamp>(event.payload["idle_doing"].clone());
                if let (Some(task), Some(away), Ok(since)) = (&event.task, away, since)
                    && let Some(to) = self.wakeable(Some(&away), event).cloned()
                {
                    let about = WakeAbout::Idle {
                        task: task.clone(),
                        away,
                        since,
                        noticed: event.at,
                    };
                    wakes.push((slug.clone(), to, about));
                }
            }
            // The tasks waiting on it may be on other boards: a reconcile dispatches those that
            // became ready, and the owner of a blocked task hears of its last blocker.
            EventType::TaskDone => {
                if let Some(done) = &event.task {
                    let detail = self.client().task(done).await?;
                    // Each waiting task is read apart from the others, so a few are read at
                    // once; the results are taken in the order the finished task lists them.
                    let checks = futures_util::stream::iter(detail.blocks.iter().map(
                        |blocked| async move {
                            // One gone since (its board deleted) does not hold up the rest.
                            let t = match self.client().task(blocked).await {
                                Ok(d) => d.task,
                                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                                    return Ok(None);
                                }
                                Err(err) => return Err(err),
                            };
                            let unblocked = !(t.ready && t.auto)
                                && self.wakeable(t.owner.as_ref(), event).is_some()
                                && t.status == TaskStatus::Blocked
                                && self.blockers_done(&t).await?;
                            Ok(Some((t, unblocked)))
                        },
                    ))
                    .buffered(BLOCKED_CHECKS_AT_ONCE);
                    tokio::pin!(checks);
                    while let Some(check) = checks.next().await {
                        let Some((t, unblocked)) = check? else {
                            continue;
                        };
                        if t.ready && t.auto {
                            reconcile |= self.dispatches_here(&t.board);
                        } else if unblocked && let Some(owner) = t.owner {
                            let about = WakeAbout::Unblocked {
                                done: done.clone(),
                                task: t.id,
                            };
                            wakes.push((t.board, owner, about));
                        }
                    }
                }
            }
            // The asker. One that turns out not to be wakeable when the flush comes is handled
            // there.
            EventType::AskAnswered => {
                let asker = event.payload["agent"]
                    .as_str()
                    .and_then(|a| a.parse::<AgentId>().ok());
                let (Some(ask), Some(asker)) = (event.payload["id"].as_i64(), asker) else {
                    tracing::warn!(
                        "event #{}: ask_answered without its ask or asker",
                        event.seq
                    );
                    return Ok((false, wakes));
                };
                // In pull mode, live managed runs receive their answered-ask wake via the
                // server's `sticky_wakes` queue (`poll_sticky_wakes`), avoiding double delivery.
                let handled_by_sticky = pull_active
                    && self
                        .state
                        .managed_runs
                        .values()
                        .any(|r| r.agent_id.as_ref() == Some(&asker));
                if !handled_by_sticky && let Some(to) = self.wakeable(Some(&asker), event).cloned()
                {
                    wakes.push((slug.clone(), to, WakeAbout::Answered { ask, asker }));
                }
            }
            _ => {}
        }
        Ok((reconcile, wakes))
    }

    /// Whether every blocker of `task` is done, wherever it is.
    pub(super) async fn blockers_done(&self, task: &Task) -> Result<bool> {
        for blocker in &task.blockers {
            if self.client().task(blocker).await?.task.status != TaskStatus::Done {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether `away` showed activity after the server's notice at `noticed`: marked running
    /// and seen since. A return to running from another state drops the notice when its
    /// event arrives; this finds an owner left marked running that came back, which no
    /// state change announces. Being seen in another state does not count: a session that
    /// T3 closes marks its agent ended, which records it as seen.
    pub(super) async fn back_since(&self, away: &AgentId, noticed: Timestamp) -> Result<bool> {
        match self.client().agent_info(away).await {
            Ok(info) => Ok(info.state == AgentState::Running && info.last_seen > noticed),
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => Ok(false),
            Err(err) => Err(err),
        }
    }

    /// A lease claim this device made (the server records the claiming device).
    pub(super) fn is_own_claim(&self, event: &Event) -> bool {
        event.payload["device"].as_str() == Some(self.ctx.device.as_str())
            && event.payload["fields"] == serde_json::json!(["coordinator"])
    }

    /// `agent` when it is owned by this daemon's runner or attached interactive host and did
    /// not cause `event`. Whether it is on this device and awake is checked when the wake-up
    /// is sent.
    pub(super) fn wakeable<'a>(
        &self,
        agent: Option<&'a AgentId>,
        event: &Event,
    ) -> Option<&'a AgentId> {
        agent.filter(|a| a.as_str() != event.actor && self.owns_agent_source(a.source()))
    }

    /// Sends the queued wake-ups, one message per agent, after checking each again. The
    /// checks read only, a few agents at a time, within [`Timing::flush_budget`]; then the
    /// queues change at once, without waiting on anything, so a flush cut short at any
    /// point loses no wake-up. The sends run side by side, each given
    /// [`WAKE_SEND_TIMEOUT`], so a hanging T3 holds the daemon up once per flush, not once
    /// per agent; a flush cut short while sending counts those lines as maybe delivered.
    /// Each message ends with a [`wake_marker`]; one whose
    /// send timed out is looked for in the thread [`SEND_CHECK_AFTER`] later, while the
    /// agent's next lines wait, and its wake-ups are queued again, once, when the thread
    /// never got it (see [`UnsureWakes`]).
    /// Prunes timed-out wake-up messages older than [`WAKE_TTL`] from `state.unsure_wakes`,
    /// marks any expired [`WakeAbout::Sticky`] wake ids exhausted (clearing `sticky_resent`) so
    /// `poll_sticky_wakes` does not re-send them, and writes a Trail Rule `unsure_wake_expired`
    /// drop for each. When `sticky_only` is true, non-sticky unsure messages are left for
    /// [`Self::flush`].
    pub(super) fn prune_expired_unsure_wakes(
        &mut self,
        now: Timestamp,
        sticky_only: bool,
    ) -> usize {
        let mut expired_unsure = Vec::new();
        for (agent, unsure) in &mut self.state.unsure_wakes {
            unsure.messages.retain(|m| {
                let is_sticky = m
                    .wakes
                    .iter()
                    .any(|w| matches!(w.about, WakeAbout::Sticky { .. }));
                if sticky_only && !is_sticky {
                    return true;
                }
                let live = now - m.since < WAKE_TTL;
                if !live {
                    tracing::warn!(
                        "waking {agent}: a timed-out message was not found in time; what it \
                         carried is dropped"
                    );
                    expired_unsure.push((agent.clone(), m.clone()));
                }
                live
            });
        }
        let expired_count = expired_unsure.len();
        for (agent, msg) in expired_unsure {
            for wake in &msg.wakes {
                if let WakeAbout::Sticky { wake_id, .. } = wake.about {
                    self.sticky_exhausted.insert(wake_id);
                    self.sticky_resent.remove(&wake_id);
                }
            }
            self.record_drop(
                "unsure_wake_expired",
                msg.wakes.first().map(|w| &w.board),
                None,
                Some(&agent),
                &format!(
                    "timed-out wake-up message {} was not confirmed within WAKE_TTL ({}s)",
                    msg.digest,
                    WAKE_TTL.num_seconds()
                ),
                serde_json::to_value(&msg).unwrap_or_default(),
                now,
            );
        }
        self.state
            .unsure_wakes
            .retain(|_, unsure| !unsure.messages.is_empty());
        expired_count
    }

    pub async fn flush(&mut self, now: Timestamp) {
        self.prune_expired_unsure_wakes(now, false);
        if (self.dispatch_claim_supported == Some(true)
            || self.ctx.config.dispatch_mode == DispatchMode::Pull
            || !self.state.managed_runs.is_empty())
            && !self.wakes_unsupported
            && self
                .reachability
                .should_attempt(ReachabilityLoop::StickyWakes, now)
        {
            match self.poll_sticky_wakes(now).await {
                Ok(_) => {
                    self.reachability
                        .record_reachable(ReachabilityLoop::StickyWakes, now);
                }
                Err(err) if is_transient_unavailable(&err) => {
                    self.reachability.record_unreachable_and_log(
                        ReachabilityLoop::StickyWakes,
                        &err,
                        now,
                        self.timing.flush_every.saturating_mul(2),
                    );
                }
                Err(err) => {
                    self.reachability
                        .clear_loop_backoff(ReachabilityLoop::StickyWakes);
                    tracing::warn!("flush: polling device sticky wakes: {err:#}");
                }
            }
        }
        if !self.state.managed_runs.is_empty()
            && let Err(err) = self.flush_run_events(now).await
        {
            tracing::warn!("flush: pushing live run events: {err:#}");
        }
        if let Err(err) = self.flush_telemetry_outbox(now).await {
            tracing::warn!("flush: processing telemetry outbox: {err:#}");
        }
        let deadline = tokio::time::Instant::now() + self.timing.flush_budget;
        match self.usage.as_ref().map(|usage| usage.full_until(now)) {
            Some(Some(until)) => self.state.usage_full_until = Some(until),
            // The hold ended before its reset (the reading fell below 100 percent or went
            // stale): what it kept lives from now on, not from a reset days ahead.
            Some(None) if self.state.usage_full_until.is_some_and(|until| until > now) => {
                self.state.usage_full_until = Some(now);
            }
            Some(None) | None => {}
        }
        let agents: BTreeSet<&AgentId> = self
            .state
            .wakes
            .keys()
            .chain(self.state.unsure_wakes.iter().filter_map(|(agent, u)| {
                u.messages
                    .iter()
                    .any(|m| {
                        m.wakes
                            .iter()
                            .any(|w| !matches!(w.about, WakeAbout::Sticky { .. }))
                    })
                    .then_some(agent)
            }))
            .collect();
        let queues: Vec<(AgentId, WakeQueue, Option<UnsureWakes>)> = agents
            .into_iter()
            .map(|agent| {
                let non_sticky_unsure = self.state.unsure_wakes.get(agent).and_then(|u| {
                    let messages: Vec<UnsureMessage> = u
                        .messages
                        .iter()
                        .filter(|m| {
                            m.wakes
                                .iter()
                                .any(|w| !matches!(w.about, WakeAbout::Sticky { .. }))
                        })
                        .cloned()
                        .collect();
                    (!messages.is_empty()).then_some(UnsureWakes {
                        messages,
                        read_after: u.read_after,
                        failed_delay_secs: u.failed_delay_secs,
                    })
                });
                (
                    agent.clone(),
                    self.state.wakes.get(agent).cloned().unwrap_or_default(),
                    non_sticky_unsure,
                )
            })
            .collect();
        // Thread reads start `t3` processes: as few at once as the reconcile's checks.
        let reads = tokio::sync::Semaphore::new(THREAD_CHECKS_AT_ONCE);
        let this = &*self;
        type Read = (Checked, Option<Result<Sorted>>, Option<WakeQueue>);
        let reads = &reads;
        let checked: Vec<Read> =
            futures_util::stream::iter(queues.iter().map(|(agent, queue, unsure)| async move {
                tokio::time::timeout_at(deadline, async {
                    let look = this
                        .look_for_unsure(agent, unsure.as_ref(), now, reads)
                        .await;
                    // The wake-ups of messages the thread never got go with the queue.
                    let requeued = match &look.read {
                        Some(Ok(sorted)) if !sorted.missing.is_empty() => {
                            Some(requeue_unsure(queue.clone(), &sorted.missing))
                        }
                        _ => None,
                    };
                    let queue = requeued.as_ref().unwrap_or(queue);
                    if look.hold || queue.wakes.is_empty() {
                        return (Checked::Waiting, look.read, requeued);
                    }
                    let checked = this.check(agent, queue, now, reads).await;
                    (checked, look.read, requeued)
                })
                .await
                .unwrap_or((Checked::NotReached, None, None))
            }))
            .buffered(FLUSH_CHECKS_AT_ONCE)
            .collect()
            .await;
        let late = checked
            .iter()
            .filter(|(c, ..)| matches!(c, Checked::NotReached))
            .count();
        if late > 0 {
            tracing::warn!(
                "flush: {late} agents' wake-ups not checked within {}s; checked on the next flush",
                self.timing.flush_budget.as_secs()
            );
        }
        let mut outgoing = Vec::new();
        for ((agent, queue, _), (checked, read, requeued)) in queues.into_iter().zip(checked) {
            self.settle_look(&agent, read, now);
            let queue = requeued.unwrap_or(queue);
            if let Some(mut out) = self.apply(agent, queue, checked, now) {
                self.mark_unsure(&mut out, now);
                outgoing.push(out);
            }
        }
        // Write-before-act: durably commit `unsure_sends` and updated `sticky_wakes` to
        // `daemon.db` (`PRAGMA synchronous=FULL`) BEFORE sending any wake-up message, so a
        // hard kill mid-send never loses the unsure digest or resends twice (agent-board-539).
        if !outgoing.is_empty()
            && let Err(err) = self.save_at(now)
        {
            tracing::warn!(
                "flush: persisting unsure wake intent before send failed ({err:#}); deferring {} sends",
                outgoing.len()
            );
            for out in outgoing {
                let _ = self.settle_unsure(
                    &out.agent,
                    &out,
                    &Sent::Failed(anyhow::anyhow!("save failed")),
                );
                self.requeue(
                    out.agent,
                    WakeQueue {
                        wakes: out.wakes,
                        backoff: out.backoff,
                    },
                );
            }
            return;
        }
        self.sending = outgoing.iter().map(|out| out.agent.clone()).collect();
        let sends = outgoing
            .iter()
            .map(|out| self.send_wake(&out.agent, &out.message, out.mode));
        let results = futures_util::future::join_all(sends).await;
        self.sending.clear();
        for (out, sent) in outgoing.into_iter().zip(results) {
            self.settle(out, sent, now);
        }
        let wakes = &self.state.wakes;
        self.agents.retain(|agent, _| wakes.contains_key(agent));
        if let Err(err) = self.save_at(now) {
            tracing::warn!("flush: persisting state after wake sends failed: {err:#}");
        }
    }

    /// Reads what a flush needs to decide on `agent`'s `queue`: the agent, its runner status
    /// when needed (ended threads or `WakeAbout::Idle` busy check), and each line when it can
    /// be sent now. Changes nothing.
    pub(super) async fn check(
        &self,
        agent: &AgentId,
        queue: &WakeQueue,
        now: Timestamp,
        reads: &tokio::sync::Semaphore,
    ) -> Checked {
        let backing_off = queue.backoff.as_ref().filter(|b| now < b.retry_at);
        let (mut seen, mut read) = match self.agents.get(agent) {
            Some(seen) => (seen.clone(), false),
            // During an outage a lookup backing off costs no request.
            None if backing_off.is_some_and(|b| b.lookup) => return Checked::Waiting,
            None => match self.client().agent_info(agent).await {
                Ok(info) => {
                    let seen = Seen {
                        agent: info,
                        since: now,
                        idled: false,
                        thread: ThreadCheck::NotAsked,
                        idle_busy_until: None,
                    };
                    (seen, true)
                }
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                    return Checked::Unknown;
                }
                Err(err) => return Checked::LookupFailed(err),
            },
        };
        let mut live_status: Option<RunnerStatus> = None;
        let registered = seen.agent.cwd.clone();
        // Asked once per state change, also while a failed send backs off. A thread that goes
        // later is found by the next send that fails, which asks the runner again.
        if seen.needs_thread_check(
            &self.ctx.device,
            self.owns_agent_source(seen.agent.id.source()),
        ) {
            // Its folder: the worktree T3 names, else the one its session registered from.
            let _permit = reads.acquire().await;
            seen.thread = match self
                .agent_thread_status(agent, registered.as_deref().map(Path::new))
                .await
            {
                Ok(status) => {
                    let runnable = status.runnable;
                    live_status = Some(status);
                    if runnable {
                        ThreadCheck::Live
                    } else {
                        ThreadCheck::Gone
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        "waking {agent}: checking its ended thread: {err:#}; trying the send"
                    );
                    ThreadCheck::NoAnswer
                }
            };
            read = true;
        }
        let mut record_busy_idle_hold = false;
        let mut idle_deferred = false;
        let waited_until = self.waited_until(&seen);
        let reach = self.reach(&seen, now);
        // Before sending a `WakeAbout::Idle` notice, ask the runner (`T3::thread_info`) whether
        // the thread currently has an active or queued run (`busy`). Deferring when busy avoids
        // queueing stale away notices behind live turns.
        if backing_off.is_none()
            && matches!(reach, Reach::Now)
            && queue
                .wakes
                .iter()
                .any(|w| is_fresh(w, waited_until, now) && w.about.is_idle_for(agent))
        {
            if seen.idle_busy_until.is_some_and(|until| now < until) {
                idle_deferred = true;
            } else {
                let status = match live_status {
                    Some(status) => Ok(status),
                    None => {
                        let _permit = reads.acquire().await;
                        self.agent_thread_status(agent, registered.as_deref().map(Path::new))
                            .await
                    }
                };
                match status {
                    Ok(status) if !status.runnable => {
                        seen.thread = ThreadCheck::Gone;
                        seen.idle_busy_until = None;
                        read = true;
                    }
                    Ok(status) if status.busy => {
                        record_busy_idle_hold = seen.idle_busy_until.is_none();
                        seen.idle_busy_until = Some(now + WAKE_HOLD_MAX);
                        idle_deferred = true;
                        read = true;
                    }
                    Ok(_) => {
                        if seen.idle_busy_until.take().is_some() {
                            read = true;
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            "waking {agent}: checking thread status before idle wake: {err:#}; \
                             trying the send"
                        );
                    }
                }
            }
        }
        let reach = self.reach(&seen, now);
        let due = backing_off.is_none()
            && (matches!(reach, Reach::Now)
                || (matches!(reach, Reach::Held)
                    && queue
                        .wakes
                        .iter()
                        .any(|w| is_fresh(w, waited_until, now) && w.about.is_urgent())));
        let rechecks = if due {
            let mut lines = Vec::new();
            for wake in queue
                .wakes
                .iter()
                .filter(|w| is_fresh(w, waited_until, now))
            {
                if matches!(reach, Reach::Held) && !wake.about.is_urgent() {
                    lines.push(WakeCheck::Deferred);
                } else if idle_deferred && wake.about.is_idle_for(agent) {
                    lines.push(WakeCheck::DeferredBusy);
                } else {
                    lines.push(WakeCheck::Checked(self.recheck(agent, wake, now).await));
                }
            }
            Some(lines)
        } else {
            None
        };
        Checked::Known {
            seen: Box::new(seen),
            read,
            rechecks,
            record_busy_idle_hold,
        }
    }

    /// Settles `queue`, as [`Self::check`] read it, from what that found: drops wake-ups
    /// past their time to live, keeps those for later (held, paused, backing off, not
    /// checked, or a check that failed on a transient error), passes answers the agent
    /// cannot be woken for to the dispatcher, and returns the message to send, if any.
    /// Wake-ups queued for the agent since the check wait for the next flush.
    pub(super) fn apply(
        &mut self,
        agent: AgentId,
        queue: WakeQueue,
        checked: Checked,
        now: Timestamp,
    ) -> Option<Outgoing> {
        let meanwhile: Vec<Wake> = self
            .state
            .wakes
            .remove(&agent)
            .map(|kept| {
                kept.wakes
                    .into_iter()
                    .filter(|w| !queue.wakes.contains(w))
                    .collect()
            })
            .unwrap_or_default();
        let out = self.decide(&agent, queue, checked, now);
        for wake in meanwhile {
            self.queue(agent.clone(), wake);
        }
        out
    }

    pub(super) fn decide(
        &mut self,
        agent: &AgentId,
        mut queue: WakeQueue,
        checked: Checked,
        now: Timestamp,
    ) -> Option<Outgoing> {
        let (seen, rechecks, record_busy_idle_hold) = match checked {
            Checked::NotReached | Checked::Waiting => {
                self.requeue(agent.clone(), queue);
                return None;
            }
            // Unknown to the server: its answers and idle notices go to the dispatcher.
            Checked::Unknown => {
                let unheard = self.forward(agent, &mut queue.wakes, true, now);
                if unheard > 0 {
                    tracing::warn!(
                        "waking {agent}: unknown to the server; {unheard} answers to its asks \
                         or idle notices dropped: this device does not dispatch their boards"
                    );
                }
                if !queue.wakes.is_empty() {
                    self.record_drop(
                        "wake_unknown_agent",
                        queue.wakes.first().map(|w| &w.board),
                        None,
                        Some(agent),
                        &format!(
                            "agent unknown to server ({} wake-ups, {unheard} unheard)",
                            queue.wakes.len()
                        ),
                        serde_json::to_value(&queue.wakes).unwrap_or_default(),
                        now,
                    );
                }
                return None;
            }
            Checked::LookupFailed(err) => {
                if is_transient(&err) {
                    let delay = back_off(&mut queue, now, true);
                    tracing::warn!("waking {agent}: {err:#}; trying again in {delay}");
                    self.requeue(agent.clone(), queue);
                } else {
                    tracing::warn!("waking {agent}: {err:#}; dropped");
                    self.record_drop(
                        "wake_lookup_failed",
                        queue.wakes.first().map(|w| &w.board),
                        None,
                        Some(agent),
                        &format!("non-transient agent lookup failure: {err:#}"),
                        serde_json::to_value(&queue.wakes).unwrap_or_default(),
                        now,
                    );
                }
                return None;
            }
            Checked::Known {
                seen,
                read,
                rechecks,
                record_busy_idle_hold,
            } => {
                if read {
                    self.agents.insert(agent.clone(), (*seen).clone());
                }
                (*seen, rechecks, record_busy_idle_hold)
            }
        };
        let waited_until = self.waited_until(&seen);
        let mut expired_wakes = Vec::new();
        queue.wakes.retain(|w| {
            let fresh = is_fresh(w, waited_until, now);
            if !fresh {
                tracing::warn!("waking {agent}: not delivered in time; dropped");
                expired_wakes.push(w.clone());
            }
            fresh
        });
        if !expired_wakes.is_empty() {
            self.record_drop(
                "wake_expired",
                expired_wakes.first().map(|w| &w.board),
                None,
                Some(agent),
                &format!(
                    "{} wake-up(s) exceeded WAKE_TTL ({}s) before delivery",
                    expired_wakes.len(),
                    WAKE_TTL.num_seconds()
                ),
                serde_json::to_value(&expired_wakes).unwrap_or_default(),
                now,
            );
        }
        match self.reach(&seen, now) {
            Reach::Now => {}
            // Non-urgent lines are held while the agent runs; urgent wakes (ask answers)
            // bypass the hold and steer via `SendMode::Auto`.
            Reach::Held => {
                if !queue.wakes.iter().any(|w| w.about.is_urgent()) {
                    self.requeue(agent.clone(), queue);
                    return None;
                }
            }
            // Kept whole for the reset of the full usage window.
            Reach::Full => {
                self.requeue(agent.clone(), queue);
                return None;
            }
            // Kept for the reset.
            Reach::Paused => {
                // Waiting for a usage-limit reset is not being away: its idle notices no
                // longer hold, so none is sent at the reset.
                queue
                    .wakes
                    .retain(|w| !matches!(&w.about, WakeAbout::Idle { away, .. } if away == agent));
                self.requeue(agent.clone(), queue);
                return None;
            }
            // Another device's, or not to be woken by the daemon: its answers go to the
            // dispatcher, and so do its idle notices when no device can wake it; the rest
            // is not ours to send.
            Reach::Never(why) => {
                let idle = matches!(why, Unreachable::NotT3 | Unreachable::ThreadGone);
                let dropped = queue
                    .wakes
                    .iter()
                    .filter(|w| !passed_on(agent, &w.about, idle))
                    .count();
                let unheard = self.forward(agent, &mut queue.wakes, idle, now);
                if !why.expected() {
                    if dropped > 0 {
                        tracing::warn!("waking {agent}: {why}; {dropped} wake-ups dropped");
                    }
                    if unheard > 0 {
                        tracing::warn!(
                            "waking {agent}: {why}; {unheard} answers to its asks or idle \
                             notices dropped: this device does not dispatch their boards"
                        );
                    }
                    if dropped > 0 || unheard > 0 {
                        self.record_drop(
                            "wake_unreachable",
                            queue.wakes.first().map(|w| &w.board),
                            None,
                            Some(agent),
                            &format!("{why} ({dropped} dropped, {unheard} unheard)"),
                            serde_json::to_value(&queue.wakes).unwrap_or_default(),
                            now,
                        );
                    }
                }
                return None;
            }
        }
        // A failed send is backing off.
        let Some(rechecks) = rechecks else {
            self.requeue(agent.clone(), queue);
            return None;
        };
        let backoff = queue.backoff.clone();
        let mut sent = Vec::new();
        let mut lines = Vec::new();
        let mut deferred_busy = Vec::new();
        for (wake, outcome) in std::mem::take(&mut queue.wakes).into_iter().zip(rechecks) {
            match outcome {
                WakeCheck::Checked(Ok(Some(line))) => {
                    if !lines.contains(&line) {
                        lines.push(line);
                    }
                    sent.push(wake);
                }
                WakeCheck::Checked(Ok(None)) => {}
                WakeCheck::Checked(Err(err)) => {
                    tracing::warn!("waking {agent}: {err:#}");
                    if is_transient(&err) {
                        queue.wakes.push(wake);
                    } else {
                        self.record_drop(
                            "wake_recheck_failed",
                            Some(&wake.board),
                            None,
                            Some(agent),
                            &format!("non-transient wake recheck error: {err:#}"),
                            serde_json::to_value(&wake).unwrap_or_default(),
                            now,
                        );
                    }
                }
                WakeCheck::Deferred => {
                    queue.wakes.push(wake);
                }
                WakeCheck::DeferredBusy => {
                    deferred_busy.push(wake.clone());
                    queue.wakes.push(wake);
                }
            }
        }
        if record_busy_idle_hold && !deferred_busy.is_empty() {
            let task_id = deferred_busy.iter().find_map(|w| match &w.about {
                WakeAbout::Idle { task, .. } => Some(task),
                _ => None,
            });
            tracing::info!(
                "waking {agent}: {} reports active run (busy); deferring {} idle wake-up(s) for {}s",
                self.runner.kind(),
                deferred_busy.len(),
                WAKE_HOLD_MAX.num_seconds()
            );
            self.record_drop(
                "wake_idle_deferred_busy",
                deferred_busy.first().map(|w| &w.board),
                task_id,
                Some(agent),
                &format!(
                    "runner {} reports active run (busy); deferring {} idle wake-up(s) for {}s",
                    self.runner.kind(),
                    deferred_busy.len(),
                    WAKE_HOLD_MAX.num_seconds()
                ),
                serde_json::to_value(&deferred_busy).unwrap_or_default(),
                now,
            );
        }
        self.requeue(agent.clone(), queue);
        if lines.is_empty() {
            return None;
        }
        let mode = if sent.iter().any(|w| w.about.is_urgent()) {
            SendMode::Auto
        } else {
            SendMode::Queue
        };
        Some(Outgoing {
            agent: agent.clone(),
            message: format!("{}\n{WAKE_END}", lines.join("\n")),
            mode,
            wakes: sent,
            backoff,
            unsure: None,
        })
    }

    /// Puts `queue` back for a later flush, after wake-ups queued for `agent` meanwhile.
    pub(super) fn requeue(&mut self, agent: AgentId, queue: WakeQueue) {
        if queue.wakes.is_empty() {
            return;
        }
        let backoff = queue.backoff;
        for wake in queue.wakes {
            self.queue(agent.clone(), wake);
        }
        if let Some(backoff) = backoff
            && let Some(kept) = self.state.wakes.get_mut(&agent)
        {
            kept.backoff = Some(backoff);
        }
    }

    /// Owes the dispatcher the step of each wake-up [`passed_on`] names once no device can
    /// wake `from` (`idle`), once each: an answer or an idle notice no one hears of would
    /// stall its task (see [`Owed`]). Until then the wake-up waits for `from`. Returns how
    /// many are on a board this device does not dispatch; a queue kept for later tries those
    /// again.
    pub(super) fn forward(
        &mut self,
        from: &AgentId,
        wakes: &mut [Wake],
        idle: bool,
        now: Timestamp,
    ) -> usize {
        let mut unheard = 0;
        for wake in wakes {
            if !passed_on(from, &wake.about, idle) || wake.forwarded {
                continue;
            }
            if !self.dispatching(&wake.board) {
                unheard += 1;
                continue;
            }
            if idle {
                wake.forwarded = true;
                if let Some(step) = owed_for(from, wake, now) {
                    self.owe(step);
                }
            }
        }
        unheard
    }

    /// Sends `message` to `agent`'s run through the active [`Runner`] (or directly through
    /// a matching attached [`InteractiveHost`] for local interactive sessions when the default
    /// managed runner differs) with `mode`; on a failure, checks whether the session/run is gone.
    pub(super) async fn send_wake(&self, agent: &AgentId, message: &str, mode: SendMode) -> Sent {
        let thread = agent.native();
        if let Some(host) = self.interactive_host_for_source(agent.source())
            && self.runner.kind() != host.kind()
        {
            let err =
                match tokio::time::timeout(WAKE_SEND_TIMEOUT, host.send(thread, message, mode))
                    .await
                {
                    Ok(Ok(())) => {
                        host.invalidate_running_cache();
                        return Sent::Delivered;
                    }
                    Ok(Err(err)) if err.downcast_ref::<TimedOut>().is_some() => {
                        return Sent::MaybeDelivered(err);
                    }
                    Ok(Err(err)) => err,
                    Err(_) => {
                        return Sent::MaybeDelivered(
                            TimedOut(format!("{} send {thread}", host.kind())).into(),
                        );
                    }
                };
            return match tokio::time::timeout(WAKE_SEND_TIMEOUT, host.session_info(thread)).await {
                Ok(Ok(Some(info))) if !info.runnable(None) => Sent::Gone(err),
                Ok(Ok(None)) => Sent::Gone(err),
                _ => Sent::Failed(err),
            };
        }
        let handle = RunHandle::new(self.runner.kind(), thread).with_agent_id(agent.clone());
        let msg = SteerMessage::new(message).with_mode(mode);
        let err =
            match tokio::time::timeout(WAKE_SEND_TIMEOUT, self.runner.send(&handle, &msg)).await {
                Ok(Ok(())) => {
                    self.invalidate_interactive_running_cache();
                    return Sent::Delivered;
                }
                Ok(Err(err)) if err.downcast_ref::<TimedOut>().is_some() => {
                    return Sent::MaybeDelivered(err);
                }
                Ok(Err(err)) => err,
                Err(_) => {
                    return Sent::MaybeDelivered(
                        TimedOut(format!("{} send {thread}", self.runner.kind())).into(),
                    );
                }
            };
        match tokio::time::timeout(WAKE_SEND_TIMEOUT, self.runner.status(&handle)).await {
            Ok(Ok(status)) if !status.runnable => Sent::Gone(err),
            _ => Sent::Failed(err),
        }
    }

    /// Ends `out`'s message with its [`wake_marker`]. When it carries something not sent
    /// twice yet, records it in
    /// [`WatchState::unsure_wakes`] before the send, so a flush cut short while sending
    /// leaves it to be looked for; [`Self::settle`] drops it unless the send timed out.
    pub(super) fn mark_unsure(&mut self, out: &mut Outgoing, now: Timestamp) {
        let digest = wake_digest(&out.message, now);
        out.message = format!("{}\n{}", out.message, wake_marker(&digest));
        let message = UnsureMessage {
            digest: digest.clone(),
            wakes: out.wakes.iter().filter(|w| !w.resent).cloned().collect(),
            since: now,
        };
        if message.is_empty() {
            return;
        }
        let unsure = self
            .state
            .unsure_wakes
            .entry(out.agent.clone())
            .or_default();
        unsure.messages.push(message);
        out.unsure = Some(digest);
    }

    /// Updates `agent`'s timed-out messages once `out` was sent: one that was delivered
    /// settles what earlier ones carried of the same, and one that failed is retried as a
    /// queued wake-up, not looked for. A gone thread drops them all, returning their
    /// wake-ups, which are passed on with the rest.
    pub(super) fn settle_unsure(
        &mut self,
        agent: &AgentId,
        out: &Outgoing,
        sent: &Sent,
    ) -> Vec<Wake> {
        if matches!(sent, Sent::Gone(_)) {
            return self
                .state
                .unsure_wakes
                .remove(agent)
                .into_iter()
                .flat_map(|u| u.messages)
                .flat_map(|m| m.wakes)
                .collect();
        }
        let Some(unsure) = self.state.unsure_wakes.get_mut(agent) else {
            return Vec::new();
        };
        match sent {
            Sent::MaybeDelivered(_) | Sent::Gone(_) => {}
            Sent::Failed(_) => unsure
                .messages
                .retain(|m| Some(&m.digest) != out.unsure.as_ref()),
            Sent::Delivered => {
                unsure
                    .messages
                    .retain(|m| Some(&m.digest) != out.unsure.as_ref());
                for message in &mut unsure.messages {
                    message.wakes.retain(|w| {
                        !out.wakes
                            .iter()
                            .any(|d| d.board == w.board && d.about == w.about)
                    });
                }
                unsure.messages.retain(|m| !m.is_empty());
            }
        }
        if unsure.messages.is_empty() {
            self.state.unsure_wakes.remove(agent);
        }
        Vec::new()
    }

    /// Records how sending `out` went.
    pub(super) fn settle(&mut self, out: Outgoing, sent: Sent, now: Timestamp) {
        let agent = out.agent.clone();
        let unsure_wakes = self.settle_unsure(&agent, &out, &sent);
        let recorded = out.unsure.is_some();
        let kinds = || {
            let mut kinds: Vec<&str> = out.wakes.iter().map(|w| w.about.kind()).collect();
            kinds.sort_unstable();
            kinds.dedup();
            kinds.join(", ")
        };
        match sent {
            Sent::Delivered => {
                tracing::info!("woke {agent}: {}", kinds());
                if let Some(queue) = self.state.wakes.get_mut(&agent) {
                    queue.backoff = None;
                }
            }
            Sent::MaybeDelivered(err) => {
                if recorded {
                    tracing::warn!(
                        "waking {agent} ({}): {err:#}; T3 may have delivered it, so a flush \
                         looks for it in the thread",
                        kinds()
                    );
                } else {
                    tracing::warn!(
                        "waking {agent} ({}): {err:#}; its lines were sent twice already, so \
                         not sent again",
                        kinds()
                    );
                }
            }
            Sent::Gone(err) => {
                tracing::warn!(
                    "waking {agent}: {err:#}; its thread is gone, so its wake-ups are dropped"
                );
                let mut wakes = out.wakes;
                wakes.extend(unsure_wakes);
                if let Some(queue) = self.state.wakes.remove(&agent) {
                    wakes.extend(queue.wakes);
                }
                let unheard = self.forward(&agent, &mut wakes, true, now);
                if unheard > 0 {
                    tracing::warn!(
                        "waking {agent}: {unheard} answers to its asks or idle notices dropped: \
                         this device does not dispatch their boards"
                    );
                }
                self.record_drop(
                    "wake_thread_gone",
                    wakes.first().map(|w| &w.board),
                    None,
                    Some(&agent),
                    &format!(
                        "thread gone while sending ({err:#}); {} wake-up(s) dropped ({unheard} unheard)",
                        wakes.len()
                    ),
                    serde_json::to_value(&wakes).unwrap_or_default(),
                    now,
                );
                self.agents.remove(&agent);
            }
            Sent::Failed(err) => {
                let mut queue = WakeQueue {
                    wakes: out.wakes,
                    backoff: out.backoff,
                };
                let delay = back_off(&mut queue, now, false);
                tracing::warn!("waking {agent}: {err:#}; trying again in {delay}");
                self.requeue(agent, queue);
            }
        }
    }

    /// The reset every Claude agent's wake-ups wait for at `now`: that of a full window of
    /// a fresh reading ([`Usage::full_until`]). A daemon with no reading at all keeps the
    /// reset it last waited for, as [`Self::usage_holds`] keeps its boards.
    pub(super) fn usage_full_until(&self, now: Timestamp) -> Option<Timestamp> {
        match &self.usage {
            Some(usage) => usage.full_until(now),
            None => self.state.usage_full_until.filter(|until| *until > now),
        }
    }

    /// Whether `seen`'s wake-ups can be sent at `now`.
    pub(super) fn reach(&self, seen: &Seen, now: Timestamp) -> Reach {
        Reach::of(
            seen,
            &self.ctx.device,
            self.owns_agent_source(seen.agent.id.source()),
            self.usage_full_until(now),
            now,
        )
    }

    /// The reset `seen`'s wake-ups last waited for, from which they live: its own
    /// ([`paused_until`]), or for a Claude agent that of a full usage window, the later one.
    pub(super) fn waited_until(&self, seen: &Seen) -> Option<Timestamp> {
        let full = self
            .state
            .usage_full_until
            .filter(|_| matches!(seen.agent.runtime, Runtime::Claude | Runtime::Antigravity));
        paused_until(seen).max(full)
    }

    /// The line for `wake` when what it is about still holds, else `None`.
    pub(super) async fn recheck(
        &self,
        agent: &AgentId,
        wake: &Wake,
        now: Timestamp,
    ) -> Result<Option<String>> {
        let slug = &wake.board;
        // A paused board starts no turn.
        if self
            .boards
            .get(slug)
            .is_some_and(|b| b.status == BoardStatus::Paused)
        {
            return Ok(None);
        }
        // The weekly usage at the user's reserve holds a board as a pause does, unless
        // the board is exempt from the weekly reserve.
        let reserve_exempt = self.boards.get(slug).is_some_and(|b| b.reserve_exempt);
        if !reserve_exempt
            && self
                .usage
                .as_ref()
                .is_some_and(|u| u.hard_since(now).is_some())
        {
            return Ok(None);
        }
        let line = match &wake.about {
            // Still the agent's, still blocked, and nothing left to wait on.
            WakeAbout::Unblocked { task, .. } => {
                let task = self.client().task(task).await?.task;
                let due = task.owner.as_ref() == Some(agent)
                    && task.status == TaskStatus::Blocked
                    && self.blockers_done(&task).await?;
                // A blocked reason may name another wait, such as an ask.
                let next = if task.blocked_reason.is_some() {
                    format!(
                        "check its blocked reason (task_show {}) before resuming",
                        task.id
                    )
                } else if let Some(at) = task.not_before.filter(|&at| at > now) {
                    // The server refuses the move to doing until then.
                    format!(
                        "it waits until {}; resume it then (task_update {} status=doing)",
                        at.format("%Y-%m-%d %H:%MZ"),
                        task.id
                    )
                } else {
                    format!("resume it (task_update {} status=doing)", task.id)
                };
                due.then(|| {
                    format!(
                        "board {slug}: every blocker of your blocked {} is done; {next}",
                        task.id
                    )
                })
            }
            // An answer stays answered; only its text is read.
            WakeAbout::Answered { ask, asker } if asker == agent => {
                let ask = self.client().ask(*ask).await?;
                let about = ask
                    .task
                    .as_ref()
                    .map(|t| format!(" about {t}"))
                    .unwrap_or_default();
                let answer = serde_json::to_string(ask.answer.as_deref().unwrap_or_default())?
                    .replace('<', "\\u003c")
                    .replace('>', "\\u003e");
                Some(format!(
                    "the user answered ask #{}{about}: {answer}",
                    ask.id
                ))
            }
            // Still the owner's, still in doing, and the owner not back since the notice.
            WakeAbout::Idle {
                task,
                away,
                since,
                noticed,
            } if away == agent => {
                let task = self.client().task(task).await?.task;
                let due = task.owner.as_ref() == Some(away)
                    && task.status == TaskStatus::Doing
                    && !self.back_since(away, *noticed).await?;
                let since = since.format("%Y-%m-%d %H:%MZ");
                due.then(|| {
                    format!(
                        "board {slug}: your {} is in doing, and you have been away from it \
                         since {since}. If you are waiting on an unanswered question to the \
                         user, do not override it or proceed on your own: park it instead \
                         (ask_user + status=blocked, or status=blocked with blocked_reason). \
                         Otherwise, continue it, or park it by what it waits on: review with \
                         a note naming the PR, blocked with the reason, or open with your \
                         handoff",
                        task.id
                    )
                })
            }
            WakeAbout::Resumed {
                stopped_at,
                cause,
                closing_step_ran,
            } => {
                let at = stopped_at.format("%Y-%m-%d %H:%MZ");
                let closing = if *closing_step_ran {
                    "Your closing step ran before stopping; still verify your handoff and any \
                     unfiled findings from your transcript first."
                } else {
                    "No closing step ran before stopping."
                };
                Some(format!(
                    "board {slug} resumed (stopped at {at}: {cause}; {closing}). First, before \
                     continuing your work, review your transcript from before the stop, write \
                     your handoff (handoff_set), and file any unfiled findings or sub-tasks \
                     (task_note, task_add). Then continue."
                ))
            }
            // Queued for another agent than the one it is about (or handled via sticky wakes).
            WakeAbout::Idle { .. } | WakeAbout::Answered { .. } | WakeAbout::Sticky { .. } => None,
        };
        Ok(line)
    }
}
