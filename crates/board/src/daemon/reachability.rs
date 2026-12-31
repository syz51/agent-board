//! Shared server-reachability state, exponential backoff, and WARN deduplication for
//! `board watch` background loops (`agent-board-981`).
//!
//! All 6 background loops (`daemon::flush` sticky wakes, `daemon::device_rpc`,
//! `host_report::spawn_periodic`, `daemon::follow` event stream, `daemon` device heartbeat,
//! and `daemon::reconcile_logged`) share a single [`ServerReachability`] instance:
//! - On the first [`crate::client::is_transient_unavailable`] failure (transport unreachable
//!   or transient proxy/gateway HTTP `502`/`503`/`504`), transitions to unreachable and emits
//!   one initial `WARN`.
//! - Subsequent unreachable failures across all loops are downgraded to `DEBUG` and counted,
//!   emitting at most one periodic summary `WARN` every [`UNREACHABLE_SUMMARY_EVERY`] (15m)
//!   with suppressed counts and a per-loop breakdown.
//! - Each loop backs off exponentially up to its cap while unreachable. As soon as any loop
//!   gets a server response, [`ServerReachability::record_reachable`] emits one `INFO`
//!   recovery log, clears every loop's unreachable backoff, and wakes sleeping loops via a
//!   watch channel so normal cadence resumes immediately.
//! - Non-transient errors (HTTP `4xx` and non-gateway `5xx` such as `500` `ServerError`,
//!   auth/decode errors) bypass suppression and call [`ServerReachability::clear_loop_backoff`]
//!   so they keep logging at `WARN` at normal cadence.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use board_proto::Timestamp;
use chrono::TimeDelta;
use tokio::sync::watch;

use crate::runner::{Clock, system_clock};

/// Minimum interval between periodic unreachable summary `WARN` logs (15 minutes).
pub const UNREACHABLE_SUMMARY_EVERY: Duration = Duration::from_secs(15 * 60);

/// Default maximum unreachable backoff for polling loops (5 minutes).
pub const UNREACHABLE_BACKOFF_MAX: Duration = Duration::from_secs(5 * 60);

/// Maximum unreachable reconnect backoff for the SSE event stream (2 minutes) so
/// connectivity recovery is detected promptly while other loops back off to 5 minutes.
pub const EVENT_STREAM_UNREACHABLE_BACKOFF_MAX: Duration = Duration::from_secs(2 * 60);

/// The 6 background loops in `board watch` whose unreachable failures share backoff and
/// WARN deduplication state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReachabilityLoop {
    StickyWakes,
    DeviceRpc,
    HostReport,
    EventStream,
    Heartbeat,
    Reconcile,
}

impl ReachabilityLoop {
    /// Short identifier used in periodic summary breakdown counts.
    pub const fn key(self) -> &'static str {
        match self {
            Self::StickyWakes => "sticky_wakes",
            Self::DeviceRpc => "device_rpc",
            Self::HostReport => "host_report",
            Self::EventStream => "event_stream",
            Self::Heartbeat => "heartbeat",
            Self::Reconcile => "reconcile",
        }
    }

    /// Human-readable loop prefix matching the existing `watch.log` messages.
    pub const fn context(self) -> &'static str {
        match self {
            Self::StickyWakes => "flush: polling device sticky wakes",
            Self::DeviceRpc => "device RPC poll failed",
            Self::HostReport => "periodic host report failed",
            Self::EventStream => "event stream",
            Self::Heartbeat => "device heartbeat",
            Self::Reconcile => "reconcile",
        }
    }
}

/// Configurable timing parameters for [`ServerReachability`] (overridable in unit tests).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReachabilityPolicy {
    /// Minimum elapsed time between periodic unreachable summary `WARN` logs.
    pub summary_every: Duration,
    /// Maximum unreachable backoff for polling loops.
    pub max_backoff: Duration,
    /// Maximum unreachable reconnect backoff for the SSE event stream.
    pub event_stream_max_backoff: Duration,
}

impl Default for ReachabilityPolicy {
    fn default() -> Self {
        Self {
            summary_every: UNREACHABLE_SUMMARY_EVERY,
            max_backoff: UNREACHABLE_BACKOFF_MAX,
            event_stream_max_backoff: EVENT_STREAM_UNREACHABLE_BACKOFF_MAX,
        }
    }
}

impl ReachabilityPolicy {
    fn max_backoff_for(self, loop_id: ReachabilityLoop, initial_backoff: Duration) -> Duration {
        let cap = match loop_id {
            ReachabilityLoop::EventStream => self.event_stream_max_backoff,
            _ => self.max_backoff,
        };
        cap.max(initial_backoff)
    }
}

/// What log action a loop should take after recording an unreachable error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnreachableLogAction {
    /// Transitioned from reachable to unreachable: emit the initial `WARN`.
    InitialWarn,
    /// Periodic summary window elapsed while still unreachable: emit a summary `WARN`.
    SummaryWarn {
        outage_for: Duration,
        suppressed_since_last_warn: u64,
        total_suppressed: u64,
        by_loop: BTreeMap<ReachabilityLoop, u64>,
    },
    /// Suppressed repeat unreachable failure: emit `DEBUG` only.
    SuppressedDebug { suppressed_since_last_warn: u64 },
}

/// Outcome returned by [`ServerReachability::record_unreachable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreachableDecision {
    pub action: UnreachableLogAction,
    /// Next backoff delay computed for the reporting loop.
    pub wait: Duration,
    /// Recovery generation observed under the lock; pass to
    /// [`ServerReachability::wait_recovery_after`] to wake immediately when another loop
    /// observes connectivity recovery.
    pub recovery_gen: u64,
}

#[derive(Debug, Clone)]
struct OutageState {
    since: Timestamp,
    last_warn_at: Timestamp,
    suppressed_since_last_warn: u64,
    total_suppressed: u64,
    suppressed_by_loop: BTreeMap<ReachabilityLoop, u64>,
}

#[derive(Debug, Clone, Copy)]
struct LoopBackoff {
    delay: Duration,
    recorded_at: Timestamp,
    next_attempt_at: Timestamp,
}

#[derive(Debug, Default)]
struct State {
    outage: Option<OutageState>,
    backoffs: BTreeMap<ReachabilityLoop, LoopBackoff>,
    recovery_gen: u64,
}

/// Shared reachability tracker coordinating backoff, WARN deduplication, and instant
/// recovery wakeup across all 6 `board watch` background loops.
pub struct ServerReachability {
    policy: ReachabilityPolicy,
    clock: Clock,
    state: Mutex<State>,
    recovery_tx: watch::Sender<u64>,
}

impl Default for ServerReachability {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for ServerReachability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerReachability")
            .field("policy", &self.policy)
            .field("unreachable", &self.is_unreachable())
            .finish_non_exhaustive()
    }
}

impl ServerReachability {
    /// Creates a new tracker with the default production policy and system clock.
    pub fn new() -> Self {
        Self::with_policy(ReachabilityPolicy::default())
    }

    /// Creates a new tracker with a custom [`ReachabilityPolicy`].
    pub fn with_policy(policy: ReachabilityPolicy) -> Self {
        let (recovery_tx, _) = watch::channel(0u64);
        Self {
            policy,
            clock: system_clock(),
            state: Mutex::new(State::default()),
            recovery_tx,
        }
    }

    /// Replaces the clock used by [`Self::now`] (for deterministic tests).
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Current timestamp from this tracker's clock.
    pub fn now(&self) -> Timestamp {
        (self.clock)()
    }

    /// Active reachability policy.
    pub fn policy(&self) -> ReachabilityPolicy {
        self.policy
    }

    /// Whether the board server is currently marked unreachable.
    pub fn is_unreachable(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .outage
            .is_some()
    }

    /// Subscribes to the monotonic recovery generation counter (incremented each time the
    /// daemon transitions from unreachable back to reachable).
    pub fn subscribe_recovery(&self) -> watch::Receiver<u64> {
        self.recovery_tx.subscribe()
    }

    /// Resolves as soon as the recovery generation advances strictly past `seen_gen`.
    pub async fn wait_recovery_after(&self, seen_gen: u64) {
        let mut rx = self.recovery_tx.subscribe();
        if rx.wait_for(|&g| g > seen_gen).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// Returns `true` if `loop_id` is allowed to attempt a server call at `now`.
    ///
    /// Tick-driven loops (`StickyWakes`, `Heartbeat`, `Reconcile`) check this before issuing
    /// their request so they back off cleanly between ticks without changing tick intervals.
    /// If the clock steps backward before `recorded_at`, returns `true` so a clock adjustment
    /// cannot stall polling.
    pub fn should_attempt(&self, loop_id: ReachabilityLoop, now: Timestamp) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match state.backoffs.get(&loop_id) {
            None => true,
            Some(entry) => now >= entry.next_attempt_at || now < entry.recorded_at,
        }
    }

    /// Clears `loop_id`'s unreachable backoff without marking the server recovered (used when
    /// a loop encounters a non-unreachable error so it stays on normal cadence and keeps
    /// logging `WARN` without suppression).
    pub fn clear_loop_backoff(&self, loop_id: ReachabilityLoop) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.backoffs.remove(&loop_id);
    }

    /// Records an unreachable failure for `loop_id` at `now`, advancing its exponential
    /// backoff from `initial_backoff` up to the policy cap and deciding whether to emit an
    /// initial `WARN`, a periodic summary `WARN`, or a suppressed `DEBUG` line.
    pub fn record_unreachable(
        &self,
        loop_id: ReachabilityLoop,
        now: Timestamp,
        initial_backoff: Duration,
    ) -> UnreachableDecision {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let max = self.policy.max_backoff_for(loop_id, initial_backoff);
        let wait = match state.backoffs.get(&loop_id) {
            Some(prev) => prev.delay.saturating_mul(2).min(max),
            None => initial_backoff.min(max),
        };
        let wait_delta = TimeDelta::from_std(wait).unwrap_or_else(|_| TimeDelta::seconds(300));
        state.backoffs.insert(
            loop_id,
            LoopBackoff {
                delay: wait,
                recorded_at: now,
                next_attempt_at: now + wait_delta,
            },
        );

        let summary_delta = TimeDelta::from_std(self.policy.summary_every)
            .unwrap_or_else(|_| TimeDelta::minutes(15));
        let action = match state.outage.as_mut() {
            None => {
                state.outage = Some(OutageState {
                    since: now,
                    last_warn_at: now,
                    suppressed_since_last_warn: 0,
                    total_suppressed: 0,
                    suppressed_by_loop: BTreeMap::new(),
                });
                UnreachableLogAction::InitialWarn
            }
            Some(outage) => {
                let summary_due = now >= outage.last_warn_at + summary_delta;
                if summary_due {
                    let outage_for = (now - outage.since).to_std().unwrap_or(Duration::ZERO);
                    let suppressed_since_last_warn = outage.suppressed_since_last_warn;
                    let total_suppressed = outage.total_suppressed;
                    let by_loop = std::mem::take(&mut outage.suppressed_by_loop);
                    outage.suppressed_since_last_warn = 0;
                    outage.last_warn_at = now;
                    UnreachableLogAction::SummaryWarn {
                        outage_for,
                        suppressed_since_last_warn,
                        total_suppressed,
                        by_loop,
                    }
                } else {
                    outage.suppressed_since_last_warn =
                        outage.suppressed_since_last_warn.saturating_add(1);
                    outage.total_suppressed = outage.total_suppressed.saturating_add(1);
                    *outage.suppressed_by_loop.entry(loop_id).or_insert(0) += 1;
                    UnreachableLogAction::SuppressedDebug {
                        suppressed_since_last_warn: outage.suppressed_since_last_warn,
                    }
                }
            }
        };

        UnreachableDecision {
            action,
            wait,
            recovery_gen: state.recovery_gen,
        }
    }

    /// Records an unreachable failure for `loop_id` and emits the corresponding `WARN` or
    /// `DEBUG` log line.
    pub fn record_unreachable_and_log(
        &self,
        loop_id: ReachabilityLoop,
        err: &anyhow::Error,
        now: Timestamp,
        initial_backoff: Duration,
    ) -> UnreachableDecision {
        let decision = self.record_unreachable(loop_id, now, initial_backoff);
        match &decision.action {
            UnreachableLogAction::InitialWarn => {
                tracing::warn!(
                    "{}: {err:#}; backing off {} (suppressing repeated unreachable warnings across board watch loops; periodic summary every {})",
                    loop_id.context(),
                    format_compact_duration(decision.wait),
                    format_compact_duration(self.policy.summary_every),
                );
            }
            UnreachableLogAction::SummaryWarn {
                outage_for,
                suppressed_since_last_warn,
                total_suppressed,
                by_loop,
            } => {
                let breakdown = format_loop_breakdown(by_loop);
                if breakdown.is_empty() {
                    tracing::warn!(
                        "board server still unreachable for {} ({suppressed_since_last_warn} unreachable failures suppressed since last summary, {total_suppressed} total; latest from {}: {err:#}; next retry in {})",
                        format_compact_duration(*outage_for),
                        loop_id.context(),
                        format_compact_duration(decision.wait),
                    );
                } else {
                    tracing::warn!(
                        "board server still unreachable for {} ({suppressed_since_last_warn} unreachable failures suppressed since last summary [{breakdown}], {total_suppressed} total; latest from {}: {err:#}; next retry in {})",
                        format_compact_duration(*outage_for),
                        loop_id.context(),
                        format_compact_duration(decision.wait),
                    );
                }
            }
            UnreachableLogAction::SuppressedDebug {
                suppressed_since_last_warn,
            } => {
                tracing::debug!(
                    "{}: {err:#}; retrying in {} (unreachable warning suppressed #{suppressed_since_last_warn})",
                    loop_id.context(),
                    format_compact_duration(decision.wait),
                );
            }
        }
        decision
    }

    /// Records a successful server response on `loop_id` at `now`.
    ///
    /// When transitioning from unreachable to reachable, clears every loop's backoff,
    /// broadcasts the recovery generation to wake sleeping loops immediately, logs one `INFO`
    /// recovery message, and returns `true`. Otherwise clears `loop_id`'s backoff (if any)
    /// and returns `false`.
    pub fn record_reachable(&self, loop_id: ReachabilityLoop, now: Timestamp) -> bool {
        let recovered = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(outage) = state.outage.take() {
                state.backoffs.clear();
                state.recovery_gen = state.recovery_gen.saturating_add(1);
                Some((outage, state.recovery_gen))
            } else {
                state.backoffs.remove(&loop_id);
                None
            }
        };

        if let Some((outage, next_gen)) = recovered {
            let _ = self.recovery_tx.send(next_gen);
            let outage_for = (now - outage.since).to_std().unwrap_or(Duration::ZERO);
            tracing::info!(
                "board server reachable again via {} after {} ({} unreachable failures suppressed)",
                loop_id.context(),
                format_compact_duration(outage_for),
                outage.total_suppressed,
            );
            true
        } else {
            false
        }
    }
}

fn format_loop_breakdown(by_loop: &BTreeMap<ReachabilityLoop, u64>) -> String {
    by_loop
        .iter()
        .map(|(loop_id, count)| format!("{}={count}", loop_id.key()))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn format_compact_duration(d: Duration) -> String {
    if d.is_zero() {
        return "0s".to_owned();
    }
    if d < Duration::from_secs(1) {
        return format!("{}ms", d.as_millis());
    }
    let total_secs = d.as_secs();
    if total_secs < 60 {
        return format!("{total_secs}s");
    }
    let hours = total_secs / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;
    if hours > 0 {
        match (mins, secs) {
            (0, 0) => format!("{hours}h"),
            (_, 0) => format!("{hours}h{mins}m"),
            _ => format!("{hours}h{mins}m{secs}s"),
        }
    } else if secs == 0 {
        format!("{mins}m")
    } else {
        format!("{mins}m{secs}s")
    }
}

#[cfg(test)]
pub(crate) mod test_capture {
    use std::sync::{Arc, Mutex, OnceLock};

    use tracing::Level;
    use tracing::field::{Field, Visit};
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};

    /// Keeps two inert `tracing::Dispatch` handles alive for the lifetime of the test process so
    /// `tracing-core` never enables its `DISPATCHERS.has_just_one` single-dispatcher fast path.
    ///
    /// When `has_just_one` is `true` and the sole live dispatcher is a thread-local scoped
    /// subscriber (`.with_subscriber(...)` or `tracing::subscriber::with_default(...)`), a
    /// parallel test thread with no subscriber that hits an unregistered callsite evaluates
    /// `Rebuilder::JustOne` against its own `NoSubscriber` and caches `Interest::never()`
    /// globally on that callsite — silently dropping events on the capturing thread until some
    /// later `Dispatch::new` happens to rebuild the callsite interest cache.
    fn disable_single_dispatcher_fast_path() {
        static ANCHORS: OnceLock<[tracing::Dispatch; 2]> = OnceLock::new();
        let _ = ANCHORS.get_or_init(|| {
            [
                tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()),
                tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()),
            ]
        });
    }

    #[derive(Debug, Clone)]
    pub struct CapturedEvent {
        pub level: Level,
        pub target: String,
        pub message: String,
    }

    #[derive(Debug, Default, Clone)]
    pub struct LogCapture {
        events: Arc<Mutex<Vec<CapturedEvent>>>,
    }

    impl LogCapture {
        pub fn new() -> (Self, impl tracing::Subscriber + Send + Sync) {
            disable_single_dispatcher_fast_path();
            let capture = Self::default();
            let subscriber = tracing_subscriber::registry().with(CaptureLayer {
                events: Arc::clone(&capture.events),
            });
            (capture, subscriber)
        }

        pub fn events(&self) -> Vec<CapturedEvent> {
            self.events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }

        pub fn count_level(&self, level: Level) -> usize {
            self.events()
                .into_iter()
                .filter(|e| e.level == level)
                .count()
        }

        pub fn messages_at(&self, level: Level) -> Vec<String> {
            self.events()
                .into_iter()
                .filter(|e| e.level == level)
                .map(|e| e.message)
                .collect()
        }
    }

    struct CaptureLayer {
        events: Arc<Mutex<Vec<CapturedEvent>>>,
    }

    struct MessageVisitor {
        message: String,
    }

    impl Visit for MessageVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.message = format!("{value:?}");
            }
        }

        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == "message" {
                self.message = value.to_owned();
            }
        }
    }

    impl<S: tracing::Subscriber> Layer<S> for CaptureLayer {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            // Ignore tracing events emitted by third-party dependencies (e.g. hyper_util/reqwest
            // connection/pool DEBUG logs) so tests counting board crate events do not race on
            // HTTP client internals.
            let target = event.metadata().target();
            if target != "board" && !target.starts_with("board::") {
                return;
            }
            let mut visitor = MessageVisitor {
                message: String::new(),
            };
            event.record(&mut visitor);
            self.events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(CapturedEvent {
                    level: *event.metadata().level(),
                    target: target.to_owned(),
                    message: visitor.message,
                });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone as _;
    use tracing::Level;

    fn ts(secs: i64) -> Timestamp {
        chrono::Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap()
    }

    #[test]
    fn eight_hour_outage_across_all_six_loops_bounds_warns_and_resets_on_recovery() {
        let reach = ServerReachability::new();
        let loops: [(ReachabilityLoop, Duration); 6] = [
            (ReachabilityLoop::StickyWakes, Duration::from_secs(6)),
            (ReachabilityLoop::DeviceRpc, Duration::from_secs(1)),
            (ReachabilityLoop::HostReport, Duration::from_secs(120)),
            (ReachabilityLoop::EventStream, Duration::from_secs(1)),
            (ReachabilityLoop::Heartbeat, Duration::from_secs(60)),
            (ReachabilityLoop::Reconcile, Duration::from_secs(120)),
        ];

        let mut initial_warns = 0u64;
        let mut summary_warns = 0u64;
        let mut suppressed_debugs = 0u64;
        let mut summary_suppressed_total = 0u64;

        // Simulate 8 hours (28,800s) stepped every second; each loop attempts whenever its
        // backoff permits.
        for sec in 0..=28_800i64 {
            let now = ts(sec);
            for (loop_id, initial) in loops {
                if !reach.should_attempt(loop_id, now) {
                    continue;
                }
                let decision = reach.record_unreachable(loop_id, now, initial);
                match decision.action {
                    UnreachableLogAction::InitialWarn => initial_warns += 1,
                    UnreachableLogAction::SummaryWarn {
                        suppressed_since_last_warn,
                        ..
                    } => {
                        summary_warns += 1;
                        summary_suppressed_total += suppressed_since_last_warn;
                    }
                    UnreachableLogAction::SuppressedDebug { .. } => suppressed_debugs += 1,
                }
            }
        }

        // Over 8h with 15m summary window: 1 initial WARN + <=32 periodic summary WARNs
        // (down from ~2,080 WARNs before deduplication).
        assert_eq!(initial_warns, 1);
        assert!(
            (28..=32).contains(&summary_warns),
            "expected ~31-32 periodic summary WARNs over 8h, got {summary_warns}"
        );
        assert!(suppressed_debugs > 500);
        assert!(summary_suppressed_total > 500);
        assert!(reach.is_unreachable());

        // Recovery on one loop clears backoffs for ALL 6 loops immediately.
        let mut rx = reach.subscribe_recovery();
        assert_eq!(*rx.borrow(), 0);
        assert!(reach.record_reachable(ReachabilityLoop::EventStream, ts(28_805)));
        assert!(!reach.is_unreachable());
        assert_eq!(*rx.borrow_and_update(), 1);
        // Subsequent reachable reports are quiet no-ops.
        assert!(!reach.record_reachable(ReachabilityLoop::Heartbeat, ts(28_806)));
        assert_eq!(*rx.borrow(), 1);
        for (loop_id, _) in loops {
            assert!(
                reach.should_attempt(loop_id, ts(28_805)),
                "{loop_id:?} must resume immediately after recovery"
            );
        }
    }

    #[test]
    fn logging_emits_initial_warn_periodic_summary_with_breakdown_and_recovery_info() {
        let (capture, subscriber) = test_capture::LogCapture::new();
        let reach = ServerReachability::new();
        let err = anyhow::anyhow!("board server unreachable");

        tracing::subscriber::with_default(subscriber, || {
            reach.record_unreachable_and_log(
                ReachabilityLoop::StickyWakes,
                &err,
                ts(0),
                Duration::from_secs(6),
            );
            reach.record_unreachable_and_log(
                ReachabilityLoop::DeviceRpc,
                &err,
                ts(10),
                Duration::from_secs(1),
            );
            reach.record_unreachable_and_log(
                ReachabilityLoop::Heartbeat,
                &err,
                ts(30),
                Duration::from_secs(60),
            );
            // At 15m: periodic summary WARN with suppressed breakdown.
            reach.record_unreachable_and_log(
                ReachabilityLoop::Reconcile,
                &err,
                ts(900),
                Duration::from_secs(120),
            );
            // Recovery at 16m: single INFO.
            assert!(reach.record_reachable(ReachabilityLoop::EventStream, ts(960)));
            // Second reachable call emits no extra INFO.
            assert!(!reach.record_reachable(ReachabilityLoop::Heartbeat, ts(961)));
        });

        let warns = capture.messages_at(Level::WARN);
        let debugs = capture.messages_at(Level::DEBUG);
        let infos = capture.messages_at(Level::INFO);
        assert_eq!(warns.len(), 2, "warns={warns:?}");
        assert!(
            warns[0].contains("flush: polling device sticky wakes"),
            "{}",
            warns[0]
        );
        assert!(
            warns[1].contains("still unreachable for 15m")
                && warns[1].contains("2 unreachable failures suppressed")
                && warns[1].contains("device_rpc=1")
                && warns[1].contains("heartbeat=1"),
            "{}",
            warns[1]
        );
        assert_eq!(debugs.len(), 2, "debugs={debugs:?}");
        assert_eq!(infos.len(), 1, "infos={infos:?}");
        assert!(
            infos[0].contains("reachable again via event stream after 16m")
                && infos[0].contains("2 unreachable failures suppressed"),
            "{}",
            infos[0]
        );
    }

    #[test]
    fn exponential_backoff_caps_and_backward_clock_jump_does_not_wedge() {
        let reach = ServerReachability::new();
        let d1 =
            reach.record_unreachable(ReachabilityLoop::StickyWakes, ts(0), Duration::from_secs(6));
        assert_eq!(d1.wait, Duration::from_secs(6));
        assert!(!reach.should_attempt(ReachabilityLoop::StickyWakes, ts(5)));
        assert!(reach.should_attempt(ReachabilityLoop::StickyWakes, ts(6)));

        let d2 =
            reach.record_unreachable(ReachabilityLoop::StickyWakes, ts(6), Duration::from_secs(6));
        assert_eq!(d2.wait, Duration::from_secs(12));

        // Clock steps backward before recorded_at: should_attempt must not wedge.
        assert!(reach.should_attempt(ReachabilityLoop::StickyWakes, ts(2)));

        // Event stream caps at 2m while polling loops cap at 5m.
        let mut now = 0i64;
        let mut last_event_wait = Duration::ZERO;
        for _ in 0..15 {
            let d = reach.record_unreachable(
                ReachabilityLoop::EventStream,
                ts(now),
                Duration::from_secs(1),
            );
            last_event_wait = d.wait;
            now += d.wait.as_secs() as i64;
        }
        assert_eq!(last_event_wait, EVENT_STREAM_UNREACHABLE_BACKOFF_MAX);

        // clear_loop_backoff resets only the named loop (for non-unreachable errors).
        reach.clear_loop_backoff(ReachabilityLoop::EventStream);
        assert!(reach.should_attempt(ReachabilityLoop::EventStream, ts(now)));
        assert!(!reach.should_attempt(ReachabilityLoop::StickyWakes, ts(10)));
    }

    #[test]
    fn compact_duration_formatting() {
        assert_eq!(format_compact_duration(Duration::ZERO), "0s");
        assert_eq!(format_compact_duration(Duration::from_millis(250)), "250ms");
        assert_eq!(format_compact_duration(Duration::from_secs(45)), "45s");
        assert_eq!(format_compact_duration(Duration::from_secs(900)), "15m");
        assert_eq!(format_compact_duration(Duration::from_secs(905)), "15m5s");
        assert_eq!(format_compact_duration(Duration::from_secs(7200)), "2h");
        assert_eq!(format_compact_duration(Duration::from_secs(7500)), "2h5m");
        assert_eq!(format_compact_duration(Duration::from_secs(7505)), "2h5m5s");
    }

    #[test]
    fn log_capture_receives_events_from_callsite_first_registered_on_unsubscribed_thread() {
        fn emit_unique_warn() {
            tracing::warn!("reachability log_capture concurrent callsite registration probe");
        }

        let (capture, subscriber) = test_capture::LogCapture::new();
        tracing::subscriber::with_default(subscriber, || {
            // Simulate another parallel test thread with no subscriber hitting a fresh
            // tracing callsite before this thread reaches it.
            std::thread::spawn(emit_unique_warn).join().unwrap();
            emit_unique_warn();
        });

        assert_eq!(
            capture.messages_at(Level::WARN),
            vec!["reachability log_capture concurrent callsite registration probe".to_owned()]
        );
    }

    #[test]
    fn log_capture_ignores_external_crate_targets_and_keeps_board_events() {
        let (capture, subscriber) = test_capture::LogCapture::new();
        tracing::subscriber::with_default(subscriber, || {
            tracing::debug!(
                target: "hyper_util::client::legacy::pool",
                "pooling idle connection for http://127.0.0.1:1234"
            );
            tracing::warn!(
                target: "reqwest::connect",
                "unrelated external client warning"
            );
            tracing::debug!(
                target: "board_other::noise",
                "prefix mismatch must also be ignored"
            );
            tracing::debug!("board reachability debug event");
        });

        let events = capture.events();
        assert_eq!(events.len(), 1, "expected only board event: {events:?}");
        assert_eq!(events[0].level, Level::DEBUG);
        assert_eq!(events[0].target, "board::daemon::reachability::tests");
        assert_eq!(events[0].message, "board reachability debug event");
    }
}
