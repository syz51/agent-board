//! Layer-4 `usage_pace` quota-reset auto-resume watcher (InteractiveHost-agnostic).
//!
//! Replaces T3's `autoResumeLimitedThreads`: monitors `agy usage --json` / `antigravity -p /usage`
//! (and board server usage bucket) window resets and nudges rate-limited local interactive
//! sessions via [`InteractiveHost::wake`] once quota refreshes.
//!
//! Safety & Trail Rule guarantees:
//! - Never wakes a session while any fresh quota window is still at 100% (`Usage::full_until`).
//! - Never wakes archived, settled, gone, or currently busy sessions (`InteractiveHost::session_info`).
//! - Persists a durable [`QuotaResumeRecord`] per `(agent_id, pause_key)` in `daemon.db`
//!   (`quota_resumes`) so each rate-limit pause spell is nudged at most once across ticks and
//!   restarts.
//! - Appends a Trail Rule JSONL record to `$BOARD_HOME/state/quota-resume-trail.jsonl` whenever
//!   a session is resumed or skipped due to error.

use std::io::Write as _;

use anyhow::Result;
use board_proto::{Agent, AgentId, AgentState, DeviceName, Runtime, Timestamp, Usage, UsageWindow};
use chrono::TimeDelta;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config::Home;
use crate::interactive_host::InteractiveHost;
use crate::local_db::LocalDb;

/// Trail filename under `$BOARD_HOME/state/`.
pub const QUOTA_RESUME_TRAIL_FILE: &str = "quota-resume-trail.jsonl";

/// Minimum forward shift in `resets_at` that proves a quota window rolled over to a new period.
const RESET_SHIFT_THRESHOLD: TimeDelta = TimeDelta::minutes(1);

/// Compact snapshot of the last observed usage reading, retained across ticks to detect window
/// rollover transitions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuotaSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub five_hour: Option<UsageWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seven_day: Option<UsageWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_until: Option<Timestamp>,
    pub read_at: Timestamp,
}

impl QuotaSnapshot {
    pub fn from_usage(usage: &Usage, now: Timestamp) -> Self {
        Self {
            five_hour: usage.five_hour,
            seven_day: usage.seven_day,
            full_until: usage.full_until(now),
            read_at: usage.read_at,
        }
    }
}

/// Detected quota window refresh event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaRefreshEvent {
    /// Which window refreshed (`"5h"`, `"week"`, `"5h+week"`, or `"full_until"`).
    pub window: String,
    /// Effective reset timestamp of the refreshed window.
    pub reset_at: Timestamp,
    /// Human-readable description included in the wake message and trail record.
    pub detail: String,
}

/// Durable deduplication record persisted in `daemon.db`'s `quota_resumes` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaResumeRecord {
    pub agent_id: AgentId,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_kind: Option<String>,
    /// Watermark identifying the pause spell that was resumed (`paused_until` when present,
    /// else the agent's `last_seen` when paused without a reset time).
    pub pause_key: Timestamp,
    pub resumed_at: Timestamp,
    pub reason: String,
    #[serde(default)]
    pub resume_count: u32,
}

/// One interactive session successfully nudged to resume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumedSession {
    pub agent_id: AgentId,
    pub session_id: String,
    pub reason: String,
}

/// Summary of one quota-reset auto-resume pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaResumeReport {
    pub checked: usize,
    pub resumed: usize,
    pub skipped_still_full: usize,
    pub skipped_already_resumed: usize,
    pub skipped_busy: usize,
    pub skipped_gone: usize,
    pub errors: usize,
}

impl QuotaResumeReport {
    /// Accumulates counters from another pass (e.g. an additional attached [`InteractiveHost`]).
    pub fn merge(&mut self, other: &Self) {
        let Self {
            checked,
            resumed,
            skipped_still_full,
            skipped_already_resumed,
            skipped_busy,
            skipped_gone,
            errors,
        } = *other;
        self.checked += checked;
        self.resumed += resumed;
        self.skipped_still_full += skipped_still_full;
        self.skipped_already_resumed += skipped_already_resumed;
        self.skipped_busy += skipped_busy;
        self.skipped_gone += skipped_gone;
        self.errors += errors;
    }
}

/// Stateful monitor that tracks successive [`Usage`] readings (from `agy usage --json` /
/// `antigravity -p /usage --output-format json` / server buckets) and retains the latest
/// [`QuotaRefreshEvent`] whenever a rate-limited window rolls over or clears (until explicitly
/// cleared or superseded by a new fresh 100%-full spell).
#[derive(Debug, Default, Clone)]
pub struct QuotaResetWatcher {
    last: Option<QuotaSnapshot>,
    latest_refresh: Option<QuotaRefreshEvent>,
}

impl QuotaResetWatcher {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn last_snapshot(&self) -> Option<&QuotaSnapshot> {
        self.last.as_ref()
    }

    /// Returns the currently retained [`QuotaRefreshEvent`], if any.
    pub fn latest_refresh(&self) -> Option<&QuotaRefreshEvent> {
        self.latest_refresh.as_ref()
    }

    /// Explicitly clears any retained [`QuotaRefreshEvent`].
    pub fn clear_refresh(&mut self) {
        self.latest_refresh = None;
    }

    /// Observes a new [`Usage`] reading at `now`, returning `Some(QuotaRefreshEvent)` when a
    /// previously full/expired quota window has refreshed and no window is currently at 100%.
    ///
    /// Retains the latest [`QuotaRefreshEvent`] across subsequent non-full ticks (until
    /// [`Self::clear_refresh`] is called or a new fresh 100%-full spell is observed) so
    /// transient wake or server errors on `Paused` (`paused_until = None`) sessions retry on
    /// later ticks while `daemon.db`'s `quota_resumes` table prevents duplicate wakes.
    pub fn observe(&mut self, usage: Option<&Usage>, now: Timestamp) -> Option<QuotaRefreshEvent> {
        if let Some(u) = usage
            && u.over(100, now).is_some()
        {
            self.latest_refresh = None;
            self.last = Some(QuotaSnapshot::from_usage(u, now));
            return None;
        }
        if let Some(event) = detect_quota_refresh(self.last.as_ref(), usage, now) {
            self.latest_refresh = Some(event);
        }
        if let Some(u) = usage {
            self.last = Some(QuotaSnapshot::from_usage(u, now));
        }
        self.latest_refresh.clone()
    }

    /// Parses raw `agy usage --json` / `antigravity -p /usage --output-format json` output and
    /// feeds it into [`Self::observe`].
    pub fn observe_agy_json(
        &mut self,
        json_text: &str,
        device: DeviceName,
        now: Timestamp,
    ) -> Result<Option<QuotaRefreshEvent>> {
        let Some(report) = crate::usage::parse_antigravity_cli_usage(json_text, now)? else {
            return Ok(None);
        };
        let usage = Usage {
            five_hour: report.five_hour,
            seven_day: report.seven_day,
            read_at: report.read_at,
            device,
            pace: None,
            reserve_until: None,
            reserve_prev: None,
        };
        Ok(self.observe(Some(&usage), now))
    }
}

fn window_refreshed(
    prev: Option<UsageWindow>,
    curr: Option<UsageWindow>,
    now: Timestamp,
) -> Option<Timestamp> {
    let prev = prev?;
    let curr = curr?;
    // The new window must actually have headroom (< 100%).
    if curr.percent >= 100.0 {
        return None;
    }
    // Case 1: The reset time advanced to a later window (> 1m shift) after the previous window
    // had reached 100% or crossed its reset time.
    if let (Some(prev_reset), Some(curr_reset)) = (prev.resets_at, curr.resets_at)
        && curr_reset > prev_reset + RESET_SHIFT_THRESHOLD
        && (prev.percent >= 100.0 || prev_reset <= now)
    {
        return Some(prev_reset.min(now));
    }
    // Case 2: Previous window was at 100% (even without a known future reset) and utilization
    // dropped meaningfully below 100% (e.g. window reset cleared usage).
    if prev.percent >= 100.0 && curr.percent < 99.0 {
        return Some(prev.resets_at.filter(|&r| r <= now).unwrap_or(now));
    }
    // Case 3: Previous window's reset timestamp crossed `now` (and curr is fresh & < 100%).
    if let Some(prev_reset) = prev.resets_at
        && prev_reset <= now
        && prev.percent >= 95.0
        && curr.percent < prev.percent
    {
        return Some(prev_reset);
    }
    None
}

/// Pure transition detector comparing a previous [`QuotaSnapshot`] with the current [`Usage`].
pub fn detect_quota_refresh(
    prev: Option<&QuotaSnapshot>,
    curr: Option<&Usage>,
    now: Timestamp,
) -> Option<QuotaRefreshEvent> {
    let prev = prev?;
    // If the current reading is still full at 100%, quota has NOT refreshed yet.
    if let Some(u) = curr
        && u.over(100, now).is_some()
    {
        return None;
    }
    if let Some(u) = curr
        && u.fresh(now)
    {
        let five_h = window_refreshed(prev.five_hour, u.five_hour, now);
        let week = window_refreshed(prev.seven_day, u.seven_day, now);
        match (five_h, week) {
            (Some(r1), Some(r2)) => {
                let reset_at = r1.max(r2);
                let p5 = u.five_hour.map_or(0.0, |w| w.percent);
                let pw = u.seven_day.map_or(0.0, |w| w.percent);
                return Some(QuotaRefreshEvent {
                    window: "5h+week".to_owned(),
                    reset_at,
                    detail: format!(
                        "5h ({p5:.0}% used) and weekly ({pw:.0}% used) quota windows refreshed"
                    ),
                });
            }
            (Some(reset_at), None) => {
                let p5 = u.five_hour.map_or(0.0, |w| w.percent);
                return Some(QuotaRefreshEvent {
                    window: "5h".to_owned(),
                    reset_at,
                    detail: format!("5h quota window refreshed ({p5:.0}% used)"),
                });
            }
            (None, Some(reset_at)) => {
                let pw = u.seven_day.map_or(0.0, |w| w.percent);
                return Some(QuotaRefreshEvent {
                    window: "week".to_owned(),
                    reset_at,
                    detail: format!("weekly quota window refreshed ({pw:.0}% used)"),
                });
            }
            (None, None) => {}
        }
    }
    // Fallback: a previously tracked full_until deadline has now elapsed.
    if let Some(until) = prev.full_until
        && until <= now
    {
        return Some(QuotaRefreshEvent {
            window: "full_until".to_owned(),
            reset_at: until,
            detail: format!("quota limit window reset at {}", until.to_rfc3339()),
        });
    }
    None
}

/// Formats the rate-limit auto-resume wake message delivered via [`InteractiveHost::wake`].
/// Uses T3's `RESTART_CONTINUE_RATE_LIMIT` prefix so notification classifiers recognize it as an
/// automated continuation wake rather than human input.
pub fn format_quota_resume_message(reason: &str) -> String {
    format!(
        "Continue where you left off. Your last turn stopped because the provider hit a rate limit. \
         The quota window has now refreshed ({reason}). Before you repeat an action that changes \
         state, confirm it did not already take effect."
    )
}

/// Appends one Trail Rule JSONL record under `$BOARD_HOME/state/quota-resume-trail.jsonl`.
#[allow(clippy::too_many_arguments)]
pub fn append_trail(
    home: &Home,
    now: Timestamp,
    kind: &str,
    agent_id: &AgentId,
    session_id: &str,
    host_kind: &str,
    cause: &str,
    details: Value,
) {
    let dir = home.state_dir();
    if std::fs::create_dir_all(&dir).is_err() {
        return;
    }
    let path = dir.join(QUOTA_RESUME_TRAIL_FILE);
    let record = json!({
        "at": now,
        "kind": kind,
        "agent_id": agent_id,
        "session_id": session_id,
        "host_kind": host_kind,
        "cause": cause,
        "details": details,
    });
    if let Ok(line) = serde_json::to_string(&record)
        && let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
    {
        let _ = writeln!(file, "{line}");
    }
}

/// Inspects `agents` on `device` for rate-limited interactive sessions owned by `host` and
/// nudges each eligible idle, runnable session via [`InteractiveHost::wake`] once quota has
/// refreshed.
#[allow(clippy::too_many_arguments)]
pub async fn auto_resume_limited_sessions<F>(
    home: &Home,
    db: &LocalDb,
    host: &dyn InteractiveHost,
    device: &DeviceName,
    agents: &[Agent],
    usage: Option<&Usage>,
    refresh_event: Option<&QuotaRefreshEvent>,
    is_managed: F,
    now: Timestamp,
) -> Result<(QuotaResumeReport, Vec<ResumedSession>)>
where
    F: Fn(&AgentId) -> bool,
{
    let mut report = QuotaResumeReport::default();
    let mut resumed = Vec::new();
    let host_source = host.agent_source();
    let host_kind = host.kind();
    let quota_still_full = usage.and_then(|u| u.over(100, now)).is_some();

    for agent in agents {
        if &agent.device != device || agent.id.source() != host_source || is_managed(&agent.id) {
            continue;
        }
        // Determine whether this agent is in a rate-limited pause eligible for auto-resume.
        let (pause_key, reason) = match (agent.state, agent.paused_until) {
            (AgentState::Paused | AgentState::Ended, Some(until)) if until <= now => {
                let detail = refresh_event
                    .map(|ev| ev.detail.clone())
                    .unwrap_or_else(|| format!("reset time {} reached", until.to_rfc3339()));
                (until, detail)
            }
            (AgentState::Paused, None) => {
                let Some(ev) = refresh_event else {
                    continue;
                };
                if agent.last_seen > ev.reset_at {
                    continue;
                }
                (ev.reset_at, ev.detail.clone())
            }
            _ => continue,
        };

        report.checked += 1;

        // Never resume Claude / Antigravity agents while a fresh usage reading is still 100% full.
        if quota_still_full && matches!(agent.runtime, Runtime::Claude | Runtime::Antigravity) {
            report.skipped_still_full += 1;
            continue;
        }

        // Deduplicate: resume at most once per pause spell (survives restarts via daemon.db).
        if let Ok(Some(prev)) = db.get_quota_resume(&agent.id)
            && prev.pause_key >= pause_key
        {
            report.skipped_already_resumed += 1;
            continue;
        }

        let session_id = agent.id.native();
        let info = match host.session_info(session_id).await {
            Ok(Some(info)) => info,
            Ok(None) => {
                report.skipped_gone += 1;
                continue;
            }
            Err(err) => {
                report.errors += 1;
                append_trail(
                    home,
                    now,
                    "quota_resume_info_failed",
                    &agent.id,
                    session_id,
                    host_kind,
                    &format!("session_info failed: {err:#}"),
                    json!({ "pause_key": pause_key }),
                );
                continue;
            }
        };

        if !info.runnable(None) || info.settled {
            report.skipped_gone += 1;
            continue;
        }
        if info.busy {
            report.skipped_busy += 1;
            continue;
        }

        let msg = format_quota_resume_message(&reason);
        match host.wake(session_id, &msg, false).await {
            Ok(()) => {
                let prev_count = db
                    .get_quota_resume(&agent.id)
                    .ok()
                    .flatten()
                    .map_or(0, |r| r.resume_count);
                let rec = QuotaResumeRecord {
                    agent_id: agent.id.clone(),
                    session_id: session_id.to_owned(),
                    host_kind: Some(host_kind.to_owned()),
                    pause_key,
                    resumed_at: now,
                    reason: reason.clone(),
                    resume_count: prev_count.saturating_add(1),
                };
                let _ = db.upsert_quota_resume(&rec);
                append_trail(
                    home,
                    now,
                    "quota_auto_resumed",
                    &agent.id,
                    session_id,
                    host_kind,
                    &format!("resumed rate-limited session via {host_kind}: {reason}"),
                    json!({
                        "pause_key": pause_key,
                        "resume_count": rec.resume_count,
                        "runtime": agent.runtime,
                    }),
                );
                report.resumed += 1;
                resumed.push(ResumedSession {
                    agent_id: agent.id.clone(),
                    session_id: session_id.to_owned(),
                    reason,
                });
            }
            Err(err) => {
                report.errors += 1;
                append_trail(
                    home,
                    now,
                    "quota_resume_wake_failed",
                    &agent.id,
                    session_id,
                    host_kind,
                    &format!("InteractiveHost::wake failed: {err:#}"),
                    json!({ "pause_key": pause_key, "reason": reason }),
                );
            }
        }
    }

    Ok((report, resumed))
}
