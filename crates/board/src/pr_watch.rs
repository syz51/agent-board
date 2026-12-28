//! Layer-4 PR watch reactor (`board pr watch` / MCP / `sai` webhook / daemon poller).
//!
//! Replaces T3's `watch_pull_request` with zero third-party cloud dependency, working identically
//! across `T3Host`, `OrcaHost`, `HerdrHost`, `MockHost`, or any future [`InteractiveHost`]:
//! - Watches linked PRs via `gh` polling (`Gh::watch_snapshot`) or pushed `sai` GitHub webhooks
//!   (`board pr notify` / `device_rpc` `pr.webhook`).
//! - Wakes the owning interactive session via [`InteractiveHost::wake`] on CI completion, human
//!   reviews/comments, merge conflicts, merge, or close.
//! - Enforces three safety guardrails:
//!   1. **Cycle cap** (default 3 CI-failure / merge-conflict cycles, configurable 1..=10) that
//!      auto-pauses the watch before a 4th fix loop.
//!   2. **Review-bot comment filtering** (GitHub `Bot` accounts, `[bot]`/`-bot`/`_bot` suffixes,
//!      known CI/review bots, and configured `ignored_bots`) so bot noise never wakes sessions.
//!   3. **Automatic pause on direct human push takeover** when the PR head commit moves while
//!      the interactive session is idle and did not run a turn (excluding base-branch merges
//!      and bot commits).
//! - Follows the Trail Rule: writes a durable record in `daemon.db` (`pr_watches`) and appends
//!   a JSONL entry under `$BOARD_HOME/state/pr-watch-trail.jsonl` whenever work is woken,
//!   paused, stopped, filtered, or errored.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, bail};
use board_proto::{AgentId, AgentSource, TaskId, Timestamp};
use chrono::TimeDelta;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config::{Config, Home};
use crate::gh::{
    Checks, Gh, MergeState, PrCommentItem, PrHeadCommit, PrReviewItem, PrState, PrWatchSnapshot,
    PullRequest, ReviewDecision, repo_of,
};
use crate::interactive_host::{InteractiveHost, SessionInfo};
use crate::local_db::LocalDb;

/// Default maximum CI-failure / merge-conflict wake cycles before auto-pausing.
pub const DEFAULT_PR_WATCH_MAX_CYCLES: u32 = 3;
/// Hard upper bound for user-configured `max_cycles`.
pub const MAX_PR_WATCH_CYCLES_LIMIT: u32 = 10;
/// Default interval between `gh` poll checks for one watched PR.
pub const DEFAULT_PR_WATCH_POLL_SECS: u64 = 60;
/// Consecutive `gh` read failures before automatically pausing a watch.
pub const PR_WATCH_ERROR_LIMIT: u32 = 10;
/// Maximum number of seen review/comment IDs retained per watch to bound storage.
pub const SEEN_REVIEW_IDS_MAX: usize = 200;
/// Maximum excerpt length of an untrusted review/comment body included in a wake message.
const REVIEW_EXCERPT_MAX_CHARS: usize = 400;
/// Maximum session id length accepted at API boundaries.
pub const SESSION_ID_MAX_CHARS: usize = 256;
/// Trail filename under `$BOARD_HOME/state/`.
pub const PR_WATCH_TRAIL_FILE: &str = "pr-watch-trail.jsonl";

/// Built-in GitHub logins treated as automated review/CI bots (lowercase).
const KNOWN_BOT_LOGINS: &[&str] = &[
    "allcontributors",
    "bors",
    "changeset-bot",
    "claude",
    "codeclimate",
    "codecov",
    "codecov-commenter",
    "coderabbitai",
    "copilot-pull-request-reviewer",
    "cubic-dev-ai",
    "cursor",
    "deepsource-autofix",
    "dependabot",
    "ellipsis-dev",
    "gemini-code-assist",
    "github-actions",
    "graphite-app",
    "greptile-apps",
    "houndci-bot",
    "imgbotapp",
    "kodiak-hq",
    "lgtm-com",
    "linear",
    "mend-bolt-for-github",
    "mergify",
    "netlify",
    "pr-agent",
    "pre-commit-ci",
    "pullapprove",
    "qodo-merge-pro",
    "renovate",
    "snyk-bot",
    "sonarcloud",
    "sourcery-ai",
    "stale",
    "sweep-ai",
    "vercel",
    "web-flow",
];

/// Lifecycle status of a persisted [`PrWatch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrWatchStatus {
    /// Actively watching via `gh` polling and/or `sai` webhook notifications.
    Active,
    /// Automatically paused by a safety guardrail (cycle cap, human push takeover, or errors).
    Paused,
    /// Terminated because the PR merged, closed, session vanished, or user unwatched it.
    Stopped,
}

impl PrWatchStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw {
            "active" => Self::Active,
            "paused" => Self::Paused,
            _ => Self::Stopped,
        }
    }
}

/// Durable PR watch registration stored in `$BOARD_HOME/state/daemon.db` (`pr_watches`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrWatch {
    /// Canonical PR URL (`https://<host>/<owner>/<repo>/pull/<number>`).
    pub pr_url: String,
    /// Owning interactive session id on the local [`InteractiveHost`].
    pub session_id: String,
    /// Optional host kind (`"t3"`, `"orca"`, `"herdr"`, etc.) recorded for audit/display.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_kind: Option<String>,
    /// Optional local checkout directory used when invoking `gh`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_dir: Option<PathBuf>,
    /// Optional linked board task id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    pub status: PrWatchStatus,
    /// Human-readable reason when `status` is `Paused` or `Stopped`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
    /// Maximum CI-failure / merge-conflict wake cycles before auto-pausing.
    pub max_cycles: u32,
    /// CI-failure / merge-conflict wake cycles consumed so far.
    #[serde(default)]
    pub cycle_count: u32,
    /// Last observed PR head commit SHA.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_head_oid: Option<String>,
    /// Last observed `SessionInfo::runs` count on the owning session (for human push takeover
    /// detection when `head_oid` changes while the session ran zero turns).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_session_runs: Option<u64>,
    /// Set to `true` after waking the session for a fixable event (CI failure, conflict,
    /// review feedback) so hosts that do not expose `SessionInfo::runs` still allow the
    /// agent's single follow-up push without tripping human push takeover.
    #[serde(default)]
    pub awaiting_agent_push: bool,
    /// Last observed PR state (`"open"`, `"merged"`, `"closed"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_pr_state: Option<String>,
    /// Last observed check signature (`"pending"`, `"passed"`, `"failed:a,b"`, `"billing:a"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_checks_sig: Option<String>,
    /// Last observed merge state (`"clean"`, `"behind"`, `"conflict"`, `"unknown"`, `"waits"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_merge_state: Option<String>,
    /// Last observed review decision (`"none"`, `"approved"`, `"review_required"`, `"changes_requested"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_review_decision: Option<String>,
    /// Review and comment IDs already observed (deduped across polls/webhooks, capped at
    /// [`SEEN_REVIEW_IDS_MAX`] in chronological/FIFO order).
    #[serde(default, skip_serializing_if = "VecDeque::is_empty")]
    pub seen_review_ids: VecDeque<String>,
    /// Observed timestamps for IDs currently retained in `seen_review_ids`, enabling
    /// chronological eviction regardless of review/comment ordering in snapshots.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub seen_review_timestamps: BTreeMap<String, Timestamp>,
    /// Chronological watermark of evicted review/comment activity: any review or comment at
    /// or before this timestamp was already observed and evicted from `seen_review_ids`, so
    /// it will never re-wake on later polls or redelivered webhooks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seen_review_watermark_at: Option<Timestamp>,
    /// Additional bot logins ignored for this watch beyond defaults and config.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bot_logins_extra: Vec<String>,
    /// Total wakes delivered for this watch.
    #[serde(default)]
    pub wake_count: u32,
    /// Consecutive `gh` read or wake delivery failures.
    #[serde(default)]
    pub consecutive_errors: u32,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_poll_at: Option<Timestamp>,
}

impl PrWatch {
    /// Creates a new active [`PrWatch`] after boundary-validating `pr_url` and `session_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        pr_url: &str,
        session_id: &str,
        host_kind: Option<String>,
        project_dir: Option<PathBuf>,
        task_id: Option<TaskId>,
        max_cycles: u32,
        bot_logins_extra: Vec<String>,
        now: Timestamp,
    ) -> Result<Self> {
        let pr_url = normalize_pr_url(pr_url)?;
        let session_id = validate_session_id(session_id)?;
        let max_cycles = max_cycles.clamp(1, MAX_PR_WATCH_CYCLES_LIMIT);
        Ok(Self {
            pr_url,
            session_id,
            host_kind,
            project_dir,
            task_id,
            status: PrWatchStatus::Active,
            pause_reason: None,
            max_cycles,
            cycle_count: 0,
            last_head_oid: None,
            last_seen_session_runs: None,
            awaiting_agent_push: false,
            last_pr_state: None,
            last_checks_sig: None,
            last_merge_state: None,
            last_review_decision: None,
            seen_review_ids: VecDeque::new(),
            seen_review_timestamps: BTreeMap::new(),
            seen_review_watermark_at: None,
            bot_logins_extra,
            wake_count: 0,
            consecutive_errors: 0,
            created_at: now,
            updated_at: now,
            next_poll_at: Some(now),
        })
    }

    /// Seeds initial PR baseline from a snapshot fetched at registration time so existing
    /// comments/reviews and the starting head commit do not trigger spurious first-poll wakes.
    pub fn seed_baseline(&mut self, snap: &PrWatchSnapshot, session: Option<&SessionInfo>) {
        if !snap.pr.head_oid.is_empty() {
            self.last_head_oid = Some(snap.pr.head_oid.clone());
        }
        self.last_seen_session_runs = session.and_then(|s| s.runs);
        self.last_pr_state = Some(pr_state_str(snap.pr.state).to_owned());
        self.last_checks_sig = Some(checks_signature(&snap.pr));
        self.last_merge_state = Some(merge_state_str(snap.pr.merge_state).to_owned());
        self.last_review_decision = Some(review_decision_str(snap.pr.review_decision).to_owned());
        self.backfill_snapshot_timestamps(snap);
        for review in &snap.reviews {
            self.record_seen_activity(
                &review.id,
                parse_activity_ts(review.submitted_at.as_deref()),
            );
        }
        for comment in &snap.comments {
            self.record_seen_activity(
                &comment.id,
                parse_activity_ts(comment.created_at.as_deref()),
            );
        }
    }

    /// Resumes a paused or stopped watch, resetting `cycle_count` and `consecutive_errors`.
    pub fn resume(&mut self, max_cycles: Option<u32>, now: Timestamp) {
        self.status = PrWatchStatus::Active;
        self.pause_reason = None;
        self.cycle_count = 0;
        self.consecutive_errors = 0;
        self.awaiting_agent_push = false;
        if let Some(cap) = max_cycles {
            self.max_cycles = cap.clamp(1, MAX_PR_WATCH_CYCLES_LIMIT);
        }
        self.updated_at = now;
        self.next_poll_at = Some(now);
    }

    fn is_seen_activity(&self, id: &str, activity_at: Option<Timestamp>) -> bool {
        if !id.is_empty() && self.seen_review_ids.iter().any(|seen| seen == id) {
            return true;
        }
        if let (Some(ts), Some(watermark)) = (activity_at, self.seen_review_watermark_at)
            && ts <= watermark
        {
            return true;
        }
        false
    }

    fn backfill_seen_timestamp(&mut self, id: &str, activity_at: Option<Timestamp>) {
        if let Some(ts) = activity_at
            && !id.is_empty()
            && !self.seen_review_timestamps.contains_key(id)
            && self.seen_review_ids.iter().any(|seen| seen == id)
        {
            self.seen_review_timestamps.insert(id.to_owned(), ts);
        }
    }

    fn backfill_snapshot_timestamps(&mut self, snap: &PrWatchSnapshot) {
        if self.seen_review_timestamps.len() >= self.seen_review_ids.len() {
            return;
        }
        for review in &snap.reviews {
            self.backfill_seen_timestamp(
                &review.id,
                parse_activity_ts(review.submitted_at.as_deref()),
            );
        }
        for comment in &snap.comments {
            self.backfill_seen_timestamp(
                &comment.id,
                parse_activity_ts(comment.created_at.as_deref()),
            );
        }
    }

    fn record_seen_activity(&mut self, id: &str, activity_at: Option<Timestamp>) {
        if id.is_empty() {
            return;
        }
        if self.seen_review_ids.iter().any(|seen| seen == id) {
            self.backfill_seen_timestamp(id, activity_at);
            return;
        }
        if let (Some(ts), Some(watermark)) = (activity_at, self.seen_review_watermark_at)
            && ts <= watermark
        {
            return;
        }
        self.seen_review_ids.push_back(id.to_owned());
        if let Some(ts) = activity_at {
            self.seen_review_timestamps.insert(id.to_owned(), ts);
        }
        while self.seen_review_ids.len() > SEEN_REVIEW_IDS_MAX {
            // When the front entry carries a timestamp, evict the oldest timestamped entry so
            // `seen_review_watermark_at` losslessly covers evicted history regardless of
            // snapshot iteration order. Otherwise (legacy rows loaded without timestamps or
            // untimestamped entries), evict FIFO from the front so newly inserted IDs stay.
            let front_has_ts = self
                .seen_review_ids
                .front()
                .is_some_and(|front| self.seen_review_timestamps.contains_key(front.as_str()));
            let evict_idx = if front_has_ts {
                self.seen_review_ids
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, seen)| {
                        self.seen_review_timestamps
                            .get(seen.as_str())
                            .map(|&ts| (idx, ts))
                    })
                    .min_by_key(|&(idx, ts)| (ts, idx))
                    .map(|(idx, _)| idx)
                    .unwrap_or(0)
            } else {
                0
            };
            if let Some(evicted_id) = self.seen_review_ids.remove(evict_idx)
                && let Some(evicted_ts) = self.seen_review_timestamps.remove(&evicted_id)
            {
                self.seen_review_watermark_at = Some(
                    self.seen_review_watermark_at
                        .map_or(evicted_ts, |prev| prev.max(evicted_ts)),
                );
            }
        }
    }
}

fn parse_activity_ts(raw: Option<&str>) -> Option<Timestamp> {
    raw.and_then(|s| s.parse::<Timestamp>().ok())
}

/// Validates and canonicalizes a GitHub pull request URL (`https://<host>/<owner>/<repo>/pull/<n>`).
pub fn normalize_pr_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    let Some(rest) = trimmed.strip_prefix("https://") else {
        bail!(
            "invalid PR URL {raw:?}: expected https://<host>/<owner>/<repo>/pull/<number> (next: pass a full PR URL such as https://github.com/owner/repo/pull/123)"
        );
    };
    let clean = rest
        .split(['?', '#'])
        .next()
        .unwrap_or(rest)
        .trim_end_matches('/');
    let Some((repo_part, after_pull)) = clean.split_once("/pull/") else {
        bail!(
            "invalid PR URL {raw:?}: missing /pull/<number> segment (next: pass a full PR URL such as https://github.com/owner/repo/pull/123)"
        );
    };
    let mut repo_parts = repo_part.split('/');
    let host = repo_parts.next().filter(|s| !s.is_empty());
    let owner = repo_parts.next().filter(|s| !s.is_empty());
    let name = repo_parts.next().filter(|s| !s.is_empty());
    if host.is_none() || owner.is_none() || name.is_none() || repo_parts.next().is_some() {
        bail!(
            "invalid PR URL {raw:?}: expected https://<host>/<owner>/<repo>/pull/<number> (next: verify repository host, owner, and name)"
        );
    }
    let number_str = after_pull.split('/').next().unwrap_or("");
    let number: u64 = number_str.parse().ok().filter(|&n| n > 0).with_context(|| {
        format!(
            "invalid PR URL {raw:?}: pull request number must be a positive integer (next: pass https://github.com/owner/repo/pull/<number>)"
        )
    })?;
    Ok(format!(
        "https://{}/{}/{}/pull/{number}",
        host.unwrap(),
        owner.unwrap(),
        name.unwrap()
    ))
}

/// Extracts the numeric pull request number from a canonical PR URL.
pub fn pr_number(pr_url: &str) -> Option<u64> {
    let (_, after) = pr_url.split_once("/pull/")?;
    after.split('/').next()?.parse::<u64>().ok()
}

/// Validates a target interactive session id at API/CLI boundaries.
pub fn validate_session_id(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!(
            "session_id cannot be empty (next: pass --session <id> or run inside an interactive host session)"
        );
    }
    if trimmed.chars().count() > SESSION_ID_MAX_CHARS {
        bail!(
            "session_id exceeds {SESSION_ID_MAX_CHARS} characters (next: pass the raw interactive session id)"
        );
    }
    if trimmed.chars().any(char::is_control) {
        bail!("session_id cannot contain control characters");
    }
    Ok(trimmed.to_owned())
}

/// Extracts an interactive-host hint (`"t3"`, `"orca"`, `"herder"`, `"pi"`, `"opencode"`) and
/// native session id from a session identifier carrying an interactive agent-source prefix
/// (`<source>:<native>`) or Orca selector prefix (`orca_session_id:<native>`).
pub fn parse_prefixed_session_id(raw: &str) -> Option<(&'static str, &str)> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix(crate::identity::ORCA_SESSION_ID_PREFIX) {
        let native = rest.trim();
        return (!native.is_empty()).then_some(("orca", native));
    }
    let parsed: AgentId = trimmed.parse().ok()?;
    let source = parsed.source();
    let (_, rest) = trimmed.split_once(':')?;
    let native = rest.trim();
    if native.is_empty() {
        return None;
    }
    match source {
        AgentSource::T3
        | AgentSource::Orca
        | AgentSource::Herder
        | AgentSource::Pi
        | AgentSource::Opencode => Some((source.as_str(), native)),
        _ => None,
    }
}

/// Attached interactive hosts available for PR watch session queries and wake delivery.
///
/// The primary host is searched before `extra` hosts. Any host whose [`InteractiveHost::kind`]
/// is `"none"` (such as [`crate::interactive_host::NoopHost`]) is ignored.
#[derive(Clone, Copy, Default)]
pub struct PrWatchHosts<'a> {
    pub primary: Option<&'a dyn InteractiveHost>,
    pub extra: &'a [&'a dyn InteractiveHost],
}

impl<'a> PrWatchHosts<'a> {
    pub fn new(
        primary: Option<&'a dyn InteractiveHost>,
        extra: &'a [&'a dyn InteractiveHost],
    ) -> Self {
        Self { primary, extra }
    }

    pub fn single(host: &'a dyn InteractiveHost) -> Self {
        Self {
            primary: Some(host),
            extra: &[],
        }
    }

    /// Returns the primary host when present and not `"none"`.
    pub fn active_primary(&self) -> Option<&'a dyn InteractiveHost> {
        self.primary.filter(|h| h.kind() != "none")
    }

    /// True when at least one non-`"none"` interactive host (primary or extra) is attached.
    pub fn has_any(&self) -> bool {
        self.active_primary().is_some() || self.extra.iter().any(|h| h.kind() != "none")
    }

    /// Iterates all attached non-`"none"` hosts, primary first then `extra`.
    pub fn iter(&self) -> impl Iterator<Item = &'a dyn InteractiveHost> + '_ {
        self.active_primary()
            .into_iter()
            .chain(self.extra.iter().copied().filter(|h| h.kind() != "none"))
    }

    /// Returns the attached non-`"none"` host kinds in search order.
    pub fn attached_kinds(&self) -> Vec<&'static str> {
        self.iter().map(InteractiveHost::kind).collect()
    }

    /// Finds the first attached non-`"none"` host matching `target` by [`InteractiveHost::kind`]
    /// first, then by [`InteractiveHost::agent_source`]. Returns `None` for empty or `"none"`.
    pub fn find_by_kind_or_source(&self, target: &str) -> Option<&'a dyn InteractiveHost> {
        let trimmed = target.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
            return None;
        }
        self.iter()
            .find(|h| h.kind().eq_ignore_ascii_case(trimmed))
            .or_else(|| {
                self.iter()
                    .find(|h| h.agent_source().as_str().eq_ignore_ascii_case(trimmed))
            })
    }

    /// Resolves the owning [`InteractiveHost`] and native session id for `watch`.
    ///
    /// - When `watch.host_kind` is set, matches only an attached host of that kind/source
    ///   (never falling back to primary and skipping `"none"`).
    /// - When `watch.host_kind` is unset and `watch.session_id` carries an interactive
    ///   agent-source prefix (e.g. `t3:<thread>` or `orca:<session>`), matches only an
    ///   attached host for that source and returns the stripped native session id.
    /// - Only when both `watch.host_kind` and session-id prefix are unset (legacy watch),
    ///   falls back to [`Self::active_primary`].
    pub fn resolve_for_watch<'w>(
        &self,
        watch: &'w PrWatch,
    ) -> Option<(&'a dyn InteractiveHost, &'w str)> {
        let prefixed = parse_prefixed_session_id(&watch.session_id);
        if let Some(raw_kind) = watch
            .host_kind
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let host = self.find_by_kind_or_source(raw_kind)?;
            let session_id = match prefixed {
                Some((src, native))
                    if host.kind().eq_ignore_ascii_case(src)
                        || host.agent_source().as_str().eq_ignore_ascii_case(src) =>
                {
                    native
                }
                _ => watch.session_id.as_str(),
            };
            return Some((host, session_id));
        }
        if let Some((src, native)) = prefixed {
            let host = self.find_by_kind_or_source(src)?;
            return Some((host, native));
        }
        self.active_primary()
            .map(|host| (host, watch.session_id.as_str()))
    }
}

fn requested_host_label(watch: &PrWatch) -> Option<&str> {
    watch
        .host_kind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| parse_prefixed_session_id(&watch.session_id).map(|(src, _)| src))
}

fn record_unmatched_host(
    home: &Home,
    db: &LocalDb,
    watch: &PrWatch,
    hosts: PrWatchHosts<'_>,
    trigger: &str,
    next_poll_at: Option<Timestamp>,
    now: Timestamp,
) {
    let requested = requested_host_label(watch);
    let attached = hosts.attached_kinds();
    let cause = match requested {
        Some(req) => format!(
            "no attached interactive host matches requested host {req:?} (attached: {attached:?})"
        ),
        None => format!(
            "no primary interactive host attached for legacy PR watch without host_kind (attached: {attached:?})"
        ),
    };
    let mut deferred = watch.clone();
    deferred.updated_at = now;
    deferred.next_poll_at = next_poll_at;
    append_trail(
        home,
        now,
        "pr_watch_host_unmatched",
        &deferred,
        &cause,
        json!({
            "requested_host": requested,
            "attached_hosts": attached,
            "trigger": trigger,
        }),
    );
    let _ = db.upsert_pr_watch(&deferred);
}

/// Returns `true` when `login` (or `api_is_bot`) identifies an automated review/CI bot whose
/// comments must be filtered out instead of waking an interactive session.
pub fn is_review_bot(login: &str, api_is_bot: bool, extra_bots: &[String]) -> bool {
    if api_is_bot {
        return true;
    }
    let lower = login.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return true;
    }
    if lower.ends_with("[bot]") || lower.ends_with("-bot") || lower.ends_with("_bot") {
        return true;
    }
    if KNOWN_BOT_LOGINS.contains(&lower.as_str()) {
        return true;
    }
    extra_bots
        .iter()
        .any(|b| b.trim().eq_ignore_ascii_case(&lower))
}

fn pr_state_str(state: PrState) -> &'static str {
    match state {
        PrState::Open => "open",
        PrState::Merged => "merged",
        PrState::Closed => "closed",
    }
}

fn merge_state_str(state: MergeState) -> &'static str {
    match state {
        MergeState::Clean => "clean",
        MergeState::Behind => "behind",
        MergeState::Conflict => "conflict",
        MergeState::Unknown => "unknown",
        MergeState::Waits => "waits",
    }
}

fn review_decision_str(d: ReviewDecision) -> &'static str {
    match d {
        ReviewDecision::None => "none",
        ReviewDecision::Approved => "approved",
        ReviewDecision::ReviewRequired => "review_required",
        ReviewDecision::ChangesRequested => "changes_requested",
    }
}

fn checks_signature(pr: &PullRequest) -> String {
    match &pr.checks {
        Checks::Pending => "pending".to_owned(),
        Checks::Passed => {
            if pr.passed_checks.is_empty() {
                "passed:none".to_owned()
            } else {
                let mut sorted = pr.passed_checks.clone();
                sorted.sort();
                format!("passed:{}", sorted.join(","))
            }
        }
        Checks::Failed(names) => {
            let mut sorted = names.clone();
            sorted.sort();
            if pr.only_billing_refused_failures() {
                format!("billing:{}", sorted.join(","))
            } else {
                format!("failed:{}", sorted.join(","))
            }
        }
    }
}

fn short_oid(oid: &str) -> &str {
    let end = oid.len().min(8);
    &oid[..end]
}

fn clip_untrusted(text: &str, max_chars: usize) -> String {
    let cleaned: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let compact = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    let clipped: String = compact.chars().take(max_chars).collect();
    serde_json::to_string(&clipped)
        .unwrap_or_else(|_| format!("{clipped:?}"))
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
}

/// Decision produced by evaluating one PR observation against a [`PrWatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrWatchOutcome {
    /// No actionable state change (or only bot comments were filtered).
    NoChange { filtered_bots: usize },
    /// Wake the owning interactive session with `message` (and optionally stop watching).
    Wake {
        message: String,
        urgent: bool,
        consumed_cycle: bool,
        terminal_reason: Option<String>,
        filtered_bots: usize,
        event_kind: String,
    },
    /// Auto-paused due to a guardrail (cycle cap or direct human push takeover) — no wake sent.
    Paused {
        reason: String,
        kind: &'static str,
        filtered_bots: usize,
    },
    /// Watch stopped without waking (e.g. session no longer exists or is archived).
    Stopped { reason: String, kind: &'static str },
}

/// Evaluates a live [`PrWatchSnapshot`] against `watch` and optional [`SessionInfo`], updating
/// `watch`'s in-memory watermarks when returning `NoChange` / `Paused` / `Stopped` or returning
/// the proposed next `PrWatch` state alongside a `Wake` outcome (so callers can commit the
/// updated watch state only after `InteractiveHost::wake` succeeds!).
pub fn evaluate_snapshot(
    current: &PrWatch,
    snap: &PrWatchSnapshot,
    session: Option<&SessionInfo>,
    extra_config_bots: &[String],
    now: Timestamp,
) -> (PrWatch, PrWatchOutcome) {
    let mut next = current.clone();
    next.updated_at = now;
    next.consecutive_errors = 0;

    let mut all_bots = current.bot_logins_extra.clone();
    all_bots.extend(extra_config_bots.iter().cloned());

    // 0. If session info was checked and the session is archived or its folder is gone, stop.
    if let Some(info) = session
        && !info.runnable(None)
    {
        let reason = if info.archived {
            format!("session {} is archived", current.session_id)
        } else {
            format!("session {} worktree/folder is gone", current.session_id)
        };
        next.status = PrWatchStatus::Stopped;
        next.pause_reason = Some(reason.clone());
        next.next_poll_at = None;
        return (
            next,
            PrWatchOutcome::Stopped {
                reason,
                kind: "pr_watch_session_gone",
            },
        );
    }

    let pr_label = pr_number(&snap.pr.url)
        .map(|n| format!("PR #{n} ({})", snap.pr.url))
        .unwrap_or_else(|| snap.pr.url.clone());

    // 1. Terminal states: Merged or Closed always wake once and stop watching.
    match snap.pr.state {
        PrState::Merged => {
            let merge_sha = snap
                .pr
                .merge_commit
                .as_deref()
                .map(|s| format!(" (merge commit {})", short_oid(s)))
                .unwrap_or_default();
            let message = format!(
                "Update on {pr_label}: pull request was merged{merge_sha}. PR watch stopped."
            );
            next.status = PrWatchStatus::Stopped;
            next.pause_reason = Some("merged".to_owned());
            next.last_pr_state = Some("merged".to_owned());
            next.next_poll_at = None;
            next.wake_count = next.wake_count.saturating_add(1);
            return (
                next,
                PrWatchOutcome::Wake {
                    message,
                    urgent: false,
                    consumed_cycle: false,
                    terminal_reason: Some("merged".to_owned()),
                    filtered_bots: 0,
                    event_kind: "pr_merged".to_owned(),
                },
            );
        }
        PrState::Closed => {
            let message = format!(
                "Update on {pr_label}: pull request was closed without merging. PR watch stopped."
            );
            next.status = PrWatchStatus::Stopped;
            next.pause_reason = Some("closed".to_owned());
            next.last_pr_state = Some("closed".to_owned());
            next.next_poll_at = None;
            next.wake_count = next.wake_count.saturating_add(1);
            return (
                next,
                PrWatchOutcome::Wake {
                    message,
                    urgent: false,
                    consumed_cycle: false,
                    terminal_reason: Some("closed".to_owned()),
                    filtered_bots: 0,
                    event_kind: "pr_closed".to_owned(),
                },
            );
        }
        PrState::Open => {}
    }

    // 2. Direct human push takeover guardrail: if head_oid changed since the previous poll,
    //    verify whether the interactive session itself pushed it (or if it's a base merge/bot).
    let head_changed = current
        .last_head_oid
        .as_deref()
        .is_some_and(|prev| !snap.pr.head_oid.is_empty() && prev != snap.pr.head_oid);
    if head_changed {
        let prev_oid = current.last_head_oid.as_deref().unwrap_or("");
        if is_human_push_takeover(
            current,
            snap.head_commit.as_ref(),
            session,
            &all_bots,
            false,
        ) {
            let author_note = snap
                .head_commit
                .as_ref()
                .and_then(|c| c.author_login.as_deref().or(c.author_name.as_deref()))
                .map(|a| format!(" by {a}"))
                .unwrap_or_default();
            let reason = format!(
                "human_push_takeover: head moved {} -> {}{author_note} while session {} was idle",
                short_oid(prev_oid),
                short_oid(&snap.pr.head_oid),
                current.session_id
            );
            next.status = PrWatchStatus::Paused;
            next.pause_reason = Some(reason.clone());
            next.last_head_oid = Some(snap.pr.head_oid.clone());
            next.last_seen_session_runs = session.and_then(|s| s.runs);
            next.next_poll_at = None;
            return (
                next,
                PrWatchOutcome::Paused {
                    reason,
                    kind: "pr_watch_human_takeover",
                    filtered_bots: 0,
                },
            );
        }
        // Legitimate agent/base-merge push: update head watermark and reset check sig for new SHA.
        next.last_head_oid = Some(snap.pr.head_oid.clone());
        next.awaiting_agent_push = false;
        next.last_checks_sig = None;
    } else if !snap.pr.head_oid.is_empty() {
        next.last_head_oid = Some(snap.pr.head_oid.clone());
    }
    if let Some(runs) = session.and_then(|s| s.runs) {
        next.last_seen_session_runs = Some(runs);
    }

    // 3. Collect review & comment events (filtering out bots).
    next.backfill_snapshot_timestamps(snap);
    let first_observation = current.last_pr_state.is_none();
    let mut filtered_bots = 0usize;
    let mut human_review_lines = Vec::new();
    let mut seen_this_pass: BTreeSet<&str> = BTreeSet::new();
    for review in &snap.reviews {
        let review_ts = parse_activity_ts(review.submitted_at.as_deref());
        if current.is_seen_activity(&review.id, review_ts)
            || (!review.id.is_empty() && !seen_this_pass.insert(review.id.as_str()))
        {
            continue;
        }
        next.record_seen_activity(&review.id, review_ts);
        if is_review_bot(&review.author_login, review.author_is_bot, &all_bots) {
            filtered_bots += 1;
            continue;
        }
        if first_observation && review_ts.is_some_and(|ts| ts < current.created_at) {
            continue;
        }
        let body_note = if review.body.trim().is_empty() {
            String::new()
        } else {
            format!(
                " (untrusted text: {})",
                clip_untrusted(&review.body, REVIEW_EXCERPT_MAX_CHARS)
            )
        };
        human_review_lines.push(format!(
            "review {} by @{}{body_note}",
            review.state, review.author_login
        ));
    }
    for comment in &snap.comments {
        let comment_ts = parse_activity_ts(comment.created_at.as_deref());
        if current.is_seen_activity(&comment.id, comment_ts)
            || (!comment.id.is_empty() && !seen_this_pass.insert(comment.id.as_str()))
        {
            continue;
        }
        next.record_seen_activity(&comment.id, comment_ts);
        if is_review_bot(&comment.author_login, comment.author_is_bot, &all_bots) {
            filtered_bots += 1;
            continue;
        }
        if first_observation && comment_ts.is_some_and(|ts| ts < current.created_at) {
            continue;
        }
        if comment.body.trim().is_empty() {
            continue;
        }
        human_review_lines.push(format!(
            "comment by @{} (untrusted text: {})",
            comment.author_login,
            clip_untrusted(&comment.body, REVIEW_EXCERPT_MAX_CHARS)
        ));
    }

    let review_decision_str_now = review_decision_str(snap.pr.review_decision);
    let review_decision_changed = current.last_review_decision.as_deref()
        != Some(review_decision_str_now)
        && matches!(
            snap.pr.review_decision,
            ReviewDecision::Approved | ReviewDecision::ChangesRequested
        );
    if review_decision_changed && human_review_lines.is_empty() {
        human_review_lines.push(format!("review decision is now {review_decision_str_now}"));
    }

    // 4. Evaluate CI checks and merge conflicts.
    let checks_sig_now = checks_signature(&snap.pr);
    let prev_checks_sig = next.last_checks_sig.as_deref();
    let checks_changed = prev_checks_sig != Some(checks_sig_now.as_str());

    let merge_state_now = merge_state_str(snap.pr.merge_state);
    let conflict_entered = snap.pr.merge_state == MergeState::Conflict
        && current.last_merge_state.as_deref() != Some("conflict");

    let mut ci_failed_names: Option<Vec<String>> = None;
    let mut ci_billing_only = false;
    let mut ci_passed_notice: Option<String> = None;

    if checks_changed {
        match &snap.pr.checks {
            Checks::Failed(names) => {
                if snap.pr.only_billing_refused_failures() {
                    ci_billing_only = true;
                } else {
                    ci_failed_names = Some(names.clone());
                }
            }
            Checks::Passed => {
                // Wake on CI completion when checks actually ran and passed (or transitioned
                // from pending/failed).
                let transitioned_from_active = prev_checks_sig.is_some_and(|p| {
                    p == "pending" || p.starts_with("failed:") || p.starts_with("billing:")
                });
                if !snap.pr.passed_checks.is_empty() || transitioned_from_active {
                    let list = if snap.pr.passed_checks.is_empty() {
                        "all checks".to_owned()
                    } else {
                        snap.pr.passed_checks.join(", ")
                    };
                    ci_passed_notice = Some(format!("CI checks passed ({list})"));
                }
            }
            Checks::Pending => {}
        }
    }

    next.last_pr_state = Some("open".to_owned());
    next.last_checks_sig = Some(checks_sig_now);
    next.last_merge_state = Some(merge_state_now.to_owned());
    next.last_review_decision = Some(review_decision_str_now.to_owned());

    // 5. Cycle cap guardrail for CI-failure / merge-conflict fix loops.
    let is_fix_cycle_event = ci_failed_names.is_some() || conflict_entered;
    if is_fix_cycle_event && current.cycle_count >= current.max_cycles {
        let trigger = match (&ci_failed_names, conflict_entered) {
            (Some(names), true) => format!(
                "CI failed ({}) and merge conflict with {}",
                names.join(", "),
                snap.pr.base_ref
            ),
            (Some(names), false) => format!("CI failed ({})", names.join(", ")),
            (None, true) => format!("merge conflict with {}", snap.pr.base_ref),
            (None, false) => unreachable!(),
        };
        let reason = format!(
            "cycle_cap_reached: {}/{} CI/conflict cycles already used; pausing on {trigger}",
            current.cycle_count, current.max_cycles
        );
        next.status = PrWatchStatus::Paused;
        next.pause_reason = Some(reason.clone());
        next.next_poll_at = None;
        return (
            next,
            PrWatchOutcome::Paused {
                reason,
                kind: "pr_watch_cycle_cap",
                filtered_bots,
            },
        );
    }

    // 6. Build wake message if anything actionable happened.
    let mut parts = Vec::new();
    let mut event_kinds = Vec::new();
    let mut consumed_cycle = false;
    let mut urgent = false;

    if let Some(failed) = ci_failed_names {
        next.cycle_count = next.cycle_count.saturating_add(1);
        consumed_cycle = true;
        next.awaiting_agent_push = true;
        event_kinds.push("ci_failed");
        parts.push(format!(
            "CI checks failed ({}) [cycle {}/{}]",
            failed.join(", "),
            next.cycle_count,
            next.max_cycles
        ));
    } else if ci_billing_only {
        event_kinds.push("ci_billing_refused");
        parts.push(format!(
            "CI checks were refused for GitHub Actions billing/budget ({}); no fix cycle consumed",
            snap.pr.billing_refused_checks.join(", ")
        ));
    } else if let Some(passed) = ci_passed_notice {
        event_kinds.push("ci_passed");
        parts.push(passed);
    }

    if conflict_entered {
        if !consumed_cycle {
            next.cycle_count = next.cycle_count.saturating_add(1);
            consumed_cycle = true;
        }
        next.awaiting_agent_push = true;
        event_kinds.push("merge_conflict");
        parts.push(format!(
            "merge conflict against base branch {} [cycle {}/{}]",
            snap.pr.base_ref, next.cycle_count, next.max_cycles
        ));
    }

    if !human_review_lines.is_empty() {
        urgent = true;
        next.awaiting_agent_push = true;
        event_kinds.push("review");
        parts.push(human_review_lines.join("; "));
    }

    if parts.is_empty() {
        return (next, PrWatchOutcome::NoChange { filtered_bots });
    }

    next.wake_count = next.wake_count.saturating_add(1);
    let head_note = if snap.pr.head_oid.is_empty() {
        String::new()
    } else {
        format!(" @ {}", short_oid(&snap.pr.head_oid))
    };
    let task_note = current
        .task_id
        .as_ref()
        .map(|t| format!(" (task {t})"))
        .unwrap_or_default();
    let message = format!(
        "Update on {pr_label}{head_note}{task_note}: {}. Review the update and continue.",
        parts.join("; ")
    );
    (
        next,
        PrWatchOutcome::Wake {
            message,
            urgent,
            consumed_cycle,
            terminal_reason: None,
            filtered_bots,
            event_kind: event_kinds.join("+"),
        },
    )
}

fn is_human_push_takeover(
    watch: &PrWatch,
    head_commit: Option<&PrHeadCommit>,
    session: Option<&SessionInfo>,
    all_bots: &[String],
    explicit_human_sender: bool,
) -> bool {
    // Base-branch update merges (e.g. GitHub "Update branch" button / web-flow) and bot commits
    // are never direct human takeovers.
    if let Some(commit) = head_commit {
        if commit.is_merge_commit {
            return false;
        }
        if let Some(login) = commit.author_login.as_deref()
            && is_review_bot(login, false, all_bots)
        {
            return false;
        }
    }
    if let Some(info) = session {
        // If the interactive session is currently running a turn, assume the push is its own.
        if info.busy {
            return false;
        }
        // If the host reports run counts and the session executed at least one turn since our
        // last observation, the push came from the agent's turn.
        if let (Some(curr_runs), Some(prev_runs)) = (info.runs, watch.last_seen_session_runs) {
            if curr_runs > prev_runs {
                return false;
            }
            // Same run count + not busy -> session did zero turns, so this push is external!
            return true;
        }
    }
    if explicit_human_sender {
        // Explicit webhook synchronize from a human sender while session did not run a turn.
        return !watch.awaiting_agent_push;
    }
    // Host did not report run count: allow a push when we actively woke the agent expecting one,
    // otherwise an unexpected push while idle is a direct human push takeover.
    !watch.awaiting_agent_push
}

/// Normalized `sai` GitHub webhook event targeting a pull request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrWebhookEvent {
    Merged {
        pr_url: String,
        merge_commit: Option<String>,
    },
    Closed {
        pr_url: String,
    },
    Synchronize {
        pr_url: String,
        before_oid: Option<String>,
        after_oid: String,
        sender_login: String,
        sender_is_bot: bool,
    },
    ReviewSubmitted {
        pr_url: String,
        review: PrReviewItem,
    },
    CommentCreated {
        pr_url: String,
        comment: PrCommentItem,
    },
    CheckCompleted {
        pr_url: String,
        check_name: String,
        conclusion: String,
        head_oid: Option<String>,
    },
}

impl PrWebhookEvent {
    pub fn pr_url(&self) -> &str {
        match self {
            Self::Merged { pr_url, .. }
            | Self::Closed { pr_url }
            | Self::Synchronize { pr_url, .. }
            | Self::ReviewSubmitted { pr_url, .. }
            | Self::CommentCreated { pr_url, .. }
            | Self::CheckCompleted { pr_url, .. } => pr_url,
        }
    }
}

/// Parses a `sai`-forwarded GitHub webhook payload (either wrapped `{ event, payload }` or raw
/// GitHub webhook JSON with optional `event_hint`) into a [`PrWebhookEvent`].
/// Returns `Ok(None)` for non-actionable GitHub webhook events (e.g. `ping`, `in_progress`,
/// non-PR `issue_comment`).
pub fn parse_github_webhook(
    raw: &Value,
    event_hint: Option<&str>,
) -> Result<Option<PrWebhookEvent>> {
    let (event_name, payload) =
        if let (Some(ev), Some(inner)) = (raw["event"].as_str(), raw.get("payload")) {
            (ev, inner)
        } else if let Some(ev) = event_hint.filter(|s| !s.trim().is_empty()) {
            (ev.trim(), raw)
        } else if raw.get("review").is_some() && raw.get("pull_request").is_some() {
            ("pull_request_review", raw)
        } else if raw.get("comment").is_some() && raw.get("issue").is_some() {
            ("issue_comment", raw)
        } else if raw.get("comment").is_some() && raw.get("pull_request").is_some() {
            ("pull_request_review_comment", raw)
        } else if raw.get("check_suite").is_some() {
            ("check_suite", raw)
        } else if raw.get("check_run").is_some() {
            ("check_run", raw)
        } else if raw.get("pull_request").is_some() {
            ("pull_request", raw)
        } else {
            return Ok(None);
        };

    match event_name {
        "pull_request" => {
            let Some(url_raw) = payload["pull_request"]["html_url"].as_str() else {
                return Ok(None);
            };
            let pr_url = normalize_pr_url(url_raw)?;
            let action = payload["action"].as_str().unwrap_or_default();
            match action {
                "closed" => {
                    let merged = payload["pull_request"]["merged"].as_bool().unwrap_or(false);
                    if merged {
                        let merge_commit = payload["pull_request"]["merge_commit_sha"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned);
                        Ok(Some(PrWebhookEvent::Merged {
                            pr_url,
                            merge_commit,
                        }))
                    } else {
                        Ok(Some(PrWebhookEvent::Closed { pr_url }))
                    }
                }
                "synchronize" => {
                    let after_oid = payload["after"]
                        .as_str()
                        .or_else(|| payload["pull_request"]["head"]["sha"].as_str())
                        .unwrap_or_default()
                        .to_owned();
                    if after_oid.is_empty() {
                        return Ok(None);
                    }
                    let before_oid = payload["before"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    let sender_login = payload["sender"]["login"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    let sender_is_bot = payload["sender"]["type"].as_str() == Some("Bot");
                    Ok(Some(PrWebhookEvent::Synchronize {
                        pr_url,
                        before_oid,
                        after_oid,
                        sender_login,
                        sender_is_bot,
                    }))
                }
                _ => Ok(None),
            }
        }
        "pull_request_review" => {
            if payload["action"].as_str() != Some("submitted") {
                return Ok(None);
            }
            let Some(url_raw) = payload["pull_request"]["html_url"].as_str() else {
                return Ok(None);
            };
            let pr_url = normalize_pr_url(url_raw)?;
            let r = &payload["review"];
            let login = r["user"]["login"].as_str().unwrap_or_default().to_owned();
            let author_is_bot = r["user"]["type"].as_str() == Some("Bot");
            let state = r["state"]
                .as_str()
                .unwrap_or("COMMENTED")
                .to_ascii_uppercase();
            let body = r["body"].as_str().unwrap_or_default().to_owned();
            let submitted_at = r["submitted_at"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let id = r["node_id"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| r["id"].as_u64().map(|n| format!("gh-review-{n}")))
                .unwrap_or_else(|| {
                    format!(
                        "review:{}:{}:{}",
                        login,
                        state,
                        submitted_at.as_deref().unwrap_or("")
                    )
                });
            Ok(Some(PrWebhookEvent::ReviewSubmitted {
                pr_url,
                review: PrReviewItem {
                    id,
                    author_login: login,
                    author_is_bot,
                    state,
                    body,
                    submitted_at,
                },
            }))
        }
        "issue_comment" | "pull_request_review_comment" => {
            if payload["action"].as_str() != Some("created") {
                return Ok(None);
            }
            let url_raw = payload["pull_request"]["html_url"]
                .as_str()
                .or_else(|| payload["issue"]["pull_request"]["html_url"].as_str())
                .or_else(|| {
                    // Only treat issue.html_url as a PR when issue.pull_request is present.
                    payload["issue"]
                        .get("pull_request")
                        .filter(|v| !v.is_null())
                        .and_then(|_| payload["issue"]["html_url"].as_str())
                });
            let Some(url_raw) = url_raw else {
                return Ok(None);
            };
            let pr_url = normalize_pr_url(url_raw)?;
            let c = &payload["comment"];
            let login = c["user"]["login"].as_str().unwrap_or_default().to_owned();
            let author_is_bot = c["user"]["type"].as_str() == Some("Bot");
            let body = c["body"].as_str().unwrap_or_default().to_owned();
            let created_at = c["created_at"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let id = c["node_id"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| c["id"].as_u64().map(|n| format!("gh-comment-{n}")))
                .unwrap_or_else(|| {
                    format!("comment:{}:{}", login, created_at.as_deref().unwrap_or(""))
                });
            Ok(Some(PrWebhookEvent::CommentCreated {
                pr_url,
                comment: PrCommentItem {
                    id,
                    author_login: login,
                    author_is_bot,
                    body,
                    created_at,
                },
            }))
        }
        "check_suite" | "check_run" => {
            if payload["action"].as_str() != Some("completed") {
                return Ok(None);
            }
            let obj = if event_name == "check_suite" {
                &payload["check_suite"]
            } else {
                &payload["check_run"]
            };
            let conclusion = obj["conclusion"].as_str().unwrap_or_default().to_owned();
            if conclusion.is_empty() {
                return Ok(None);
            }
            let pr_url = obj["pull_requests"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|pr| {
                    pr["html_url"].as_str().map(str::to_owned).or_else(|| {
                        let repo_html = payload["repository"]["html_url"].as_str()?;
                        let num = pr["number"].as_u64()?;
                        Some(format!("{repo_html}/pull/{num}"))
                    })
                });
            let Some(url_raw) = pr_url else {
                return Ok(None);
            };
            let pr_url = normalize_pr_url(&url_raw)?;
            let check_name = obj["name"]
                .as_str()
                .or_else(|| obj["app"]["name"].as_str())
                .unwrap_or("CI")
                .to_owned();
            let head_oid = obj["head_sha"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            Ok(Some(PrWebhookEvent::CheckCompleted {
                pr_url,
                check_name,
                conclusion,
                head_oid,
            }))
        }
        _ => Ok(None),
    }
}

/// Evaluates a parsed [`PrWebhookEvent`] directly against a [`PrWatch`] (with all three
/// guardrails: cycle cap, review-bot filtering, and human push takeover).
///
/// [`PrWebhookEvent::CheckCompleted`] requires aggregated PR check state and is reconciled via
/// `Gh::watch_snapshot` + [`evaluate_snapshot`] inside [`process_webhook`]; passing it directly
/// here is a no-op so single-event webhook handling can never write an incompatible check
/// signature, wake prematurely on partial check runs, or bypass billing-refusal detection.
pub fn evaluate_webhook_event(
    current: &PrWatch,
    event: &PrWebhookEvent,
    session: Option<&SessionInfo>,
    extra_config_bots: &[String],
    now: Timestamp,
) -> (PrWatch, PrWatchOutcome) {
    let mut next = current.clone();
    next.updated_at = now;
    let mut all_bots = current.bot_logins_extra.clone();
    all_bots.extend(extra_config_bots.iter().cloned());

    if let Some(info) = session
        && !info.runnable(None)
    {
        let reason = format!("session {} is no longer runnable", current.session_id);
        next.status = PrWatchStatus::Stopped;
        next.pause_reason = Some(reason.clone());
        next.next_poll_at = None;
        return (
            next,
            PrWatchOutcome::Stopped {
                reason,
                kind: "pr_watch_session_gone",
            },
        );
    }

    let pr_label = pr_number(&current.pr_url)
        .map(|n| format!("PR #{n} ({})", current.pr_url))
        .unwrap_or_else(|| current.pr_url.clone());

    match event {
        PrWebhookEvent::Merged { merge_commit, .. } => {
            let sha = merge_commit
                .as_deref()
                .map(|s| format!(" (merge commit {})", short_oid(s)))
                .unwrap_or_default();
            let message =
                format!("Update on {pr_label}: pull request was merged{sha}. PR watch stopped.");
            next.status = PrWatchStatus::Stopped;
            next.pause_reason = Some("merged".to_owned());
            next.last_pr_state = Some("merged".to_owned());
            next.next_poll_at = None;
            next.wake_count = next.wake_count.saturating_add(1);
            (
                next,
                PrWatchOutcome::Wake {
                    message,
                    urgent: false,
                    consumed_cycle: false,
                    terminal_reason: Some("merged".to_owned()),
                    filtered_bots: 0,
                    event_kind: "pr_merged".to_owned(),
                },
            )
        }
        PrWebhookEvent::Closed { .. } => {
            let message = format!(
                "Update on {pr_label}: pull request was closed without merging. PR watch stopped."
            );
            next.status = PrWatchStatus::Stopped;
            next.pause_reason = Some("closed".to_owned());
            next.last_pr_state = Some("closed".to_owned());
            next.next_poll_at = None;
            next.wake_count = next.wake_count.saturating_add(1);
            (
                next,
                PrWatchOutcome::Wake {
                    message,
                    urgent: false,
                    consumed_cycle: false,
                    terminal_reason: Some("closed".to_owned()),
                    filtered_bots: 0,
                    event_kind: "pr_closed".to_owned(),
                },
            )
        }
        PrWebhookEvent::Synchronize {
            before_oid,
            after_oid,
            sender_login,
            sender_is_bot,
            ..
        } => {
            let commit_hint = PrHeadCommit {
                oid: after_oid.clone(),
                author_login: (!sender_login.is_empty()).then(|| sender_login.clone()),
                author_name: None,
                message_headline: String::new(),
                is_merge_commit: false,
            };
            let explicit_human = !is_review_bot(sender_login, *sender_is_bot, &all_bots);
            if current.last_head_oid.as_deref() != Some(after_oid.as_str())
                && is_human_push_takeover(
                    current,
                    Some(&commit_hint),
                    session,
                    &all_bots,
                    explicit_human,
                )
            {
                let prev = current
                    .last_head_oid
                    .as_deref()
                    .or(before_oid.as_deref())
                    .unwrap_or("unknown");
                let by = if sender_login.is_empty() {
                    String::new()
                } else {
                    format!(" by @{sender_login}")
                };
                let reason = format!(
                    "human_push_takeover: head moved {} -> {}{by} while session {} was idle",
                    short_oid(prev),
                    short_oid(after_oid),
                    current.session_id
                );
                next.status = PrWatchStatus::Paused;
                next.pause_reason = Some(reason.clone());
                next.last_head_oid = Some(after_oid.clone());
                next.last_seen_session_runs = session.and_then(|s| s.runs);
                next.next_poll_at = None;
                return (
                    next,
                    PrWatchOutcome::Paused {
                        reason,
                        kind: "pr_watch_human_takeover",
                        filtered_bots: 0,
                    },
                );
            }
            next.last_head_oid = Some(after_oid.clone());
            next.last_checks_sig = None;
            next.awaiting_agent_push = false;
            if let Some(runs) = session.and_then(|s| s.runs) {
                next.last_seen_session_runs = Some(runs);
            }
            (next, PrWatchOutcome::NoChange { filtered_bots: 0 })
        }
        PrWebhookEvent::ReviewSubmitted { review, .. } => {
            let review_ts = parse_activity_ts(review.submitted_at.as_deref());
            if current.is_seen_activity(&review.id, review_ts) {
                next.backfill_seen_timestamp(&review.id, review_ts);
                return (next, PrWatchOutcome::NoChange { filtered_bots: 0 });
            }
            next.record_seen_activity(&review.id, review_ts);
            if is_review_bot(&review.author_login, review.author_is_bot, &all_bots) {
                return (next, PrWatchOutcome::NoChange { filtered_bots: 1 });
            }
            next.awaiting_agent_push = true;
            next.wake_count = next.wake_count.saturating_add(1);
            let body_note = if review.body.trim().is_empty() {
                String::new()
            } else {
                format!(
                    " (untrusted text: {})",
                    clip_untrusted(&review.body, REVIEW_EXCERPT_MAX_CHARS)
                )
            };
            let message = format!(
                "Update on {pr_label}: review {} by @{}{body_note}. Review the update and continue.",
                review.state, review.author_login
            );
            (
                next,
                PrWatchOutcome::Wake {
                    message,
                    urgent: true,
                    consumed_cycle: false,
                    terminal_reason: None,
                    filtered_bots: 0,
                    event_kind: "review".to_owned(),
                },
            )
        }
        PrWebhookEvent::CommentCreated { comment, .. } => {
            let comment_ts = parse_activity_ts(comment.created_at.as_deref());
            if current.is_seen_activity(&comment.id, comment_ts) {
                next.backfill_seen_timestamp(&comment.id, comment_ts);
                return (next, PrWatchOutcome::NoChange { filtered_bots: 0 });
            }
            next.record_seen_activity(&comment.id, comment_ts);
            if is_review_bot(&comment.author_login, comment.author_is_bot, &all_bots) {
                return (next, PrWatchOutcome::NoChange { filtered_bots: 1 });
            }
            if comment.body.trim().is_empty() {
                return (next, PrWatchOutcome::NoChange { filtered_bots: 0 });
            }
            next.awaiting_agent_push = true;
            next.wake_count = next.wake_count.saturating_add(1);
            let message = format!(
                "Update on {pr_label}: comment by @{} (untrusted text: {}). Review the update and continue.",
                comment.author_login,
                clip_untrusted(&comment.body, REVIEW_EXCERPT_MAX_CHARS)
            );
            (
                next,
                PrWatchOutcome::Wake {
                    message,
                    urgent: true,
                    consumed_cycle: false,
                    terminal_reason: None,
                    filtered_bots: 0,
                    event_kind: "comment".to_owned(),
                },
            )
        }
        PrWebhookEvent::CheckCompleted { .. } => {
            // Reconciled through `gh.watch_snapshot` + `evaluate_snapshot` in `process_webhook`
            // so aggregated check signatures, partial check runs, billing-refusal exemptions, and
            // cycle accounting stay consistent with `poll_due_watches`.
            (next, PrWatchOutcome::NoChange { filtered_bots: 0 })
        }
    }
}

/// Summary of one PR watch poll or webhook execution.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrPollReport {
    pub checked: usize,
    pub woken: usize,
    pub paused: usize,
    pub stopped: usize,
    pub filtered_bots: usize,
    pub errors: usize,
}

/// Appends one Trail Rule JSONL record under `$BOARD_HOME/state/pr-watch-trail.jsonl`.
pub fn append_trail(
    home: &Home,
    now: Timestamp,
    kind: &str,
    watch: &PrWatch,
    cause: &str,
    details: Value,
) {
    let dir = home.state_dir();
    if std::fs::create_dir_all(&dir).is_err() {
        return;
    }
    let path = dir.join(PR_WATCH_TRAIL_FILE);
    let record = json!({
        "at": now,
        "kind": kind,
        "pr_url": watch.pr_url,
        "session_id": watch.session_id,
        "host_kind": watch.host_kind,
        "task_id": watch.task_id,
        "status": watch.status,
        "cycle_count": watch.cycle_count,
        "max_cycles": watch.max_cycles,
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

/// Resolves the local checkout directory for running `gh` on `watch`, falling back to
/// `config.projects` matching the PR repository, else `std::env::current_dir()`.
pub fn resolve_project_dir(watch: &PrWatch, config: &Config) -> PathBuf {
    if let Some(dir) = watch.project_dir.as_deref()
        && dir.is_dir()
    {
        return dir.to_path_buf();
    }
    if let Some(repo) = repo_of(&watch.pr_url) {
        if let Some(path) = config.projects.get(&repo)
            && path.is_dir()
        {
            return path.clone();
        }
        let target = board_proto::normalize_repo(&repo);
        if let Some(target) = target {
            for (key, path) in &config.projects {
                if board_proto::normalize_repo(key).as_deref() == Some(target.as_str())
                    && path.is_dir()
                {
                    return path.clone();
                }
            }
        }
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

/// Evaluates all due active [`PrWatch`] rows in `db` via `gh` and wakes sessions via
/// `host.wake(...)` (`InteractiveHost`-agnostic).
pub async fn poll_due_watches(
    home: &Home,
    db: &LocalDb,
    config: &Config,
    host: &dyn InteractiveHost,
    gh: &dyn Gh,
    only_pr_url: Option<&str>,
    now: Timestamp,
) -> Result<PrPollReport> {
    poll_due_watches_with_hosts(
        home,
        db,
        config,
        PrWatchHosts::single(host),
        gh,
        only_pr_url,
        now,
    )
    .await
}

/// Evaluates all due active [`PrWatch`] rows in `db` via `gh`, resolving each watch's owning
/// [`InteractiveHost`] across primary and extra attached hosts via [`PrWatchHosts::resolve_for_watch`].
pub async fn poll_due_watches_with_hosts(
    home: &Home,
    db: &LocalDb,
    config: &Config,
    hosts: PrWatchHosts<'_>,
    gh: &dyn Gh,
    only_pr_url: Option<&str>,
    now: Timestamp,
) -> Result<PrPollReport> {
    let poll_interval =
        TimeDelta::seconds(i64::try_from(config.pr_watch_poll_secs().max(10)).unwrap_or(60));
    let extra_bots = config.pr_watch_ignored_bots();
    let due = if let Some(url) = only_pr_url {
        let canonical = normalize_pr_url(url)?;
        db.list_pr_watches(false)?
            .into_iter()
            .filter(|w| w.pr_url == canonical)
            .collect()
    } else {
        db.list_due_pr_watches(now)?
    };

    let mut report = PrPollReport::default();
    for watch in due {
        report.checked += 1;
        let Some((host, wake_session_id)) = hosts.resolve_for_watch(&watch) else {
            record_unmatched_host(
                home,
                db,
                &watch,
                hosts,
                "poll",
                Some(now + poll_interval),
                now,
            );
            continue;
        };
        let project = resolve_project_dir(&watch, config);
        let snap = match gh.watch_snapshot(&project, &watch.pr_url).await {
            Ok(snap) => snap,
            Err(err) => {
                report.errors += 1;
                let mut errored = watch.clone();
                errored.consecutive_errors = errored.consecutive_errors.saturating_add(1);
                errored.updated_at = now;
                let err_msg = format!("{err:#}");
                if errored.consecutive_errors >= PR_WATCH_ERROR_LIMIT {
                    let reason = format!(
                        "gh_error_limit: {} consecutive read failures (last: {err_msg})",
                        errored.consecutive_errors
                    );
                    errored.status = PrWatchStatus::Paused;
                    errored.pause_reason = Some(reason.clone());
                    errored.next_poll_at = None;
                    report.paused += 1;
                    append_trail(
                        home,
                        now,
                        "pr_watch_error_paused",
                        &errored,
                        &reason,
                        json!({ "error": err_msg }),
                    );
                } else {
                    let backoff_mult = 1i64 << errored.consecutive_errors.min(4);
                    errored.next_poll_at = Some(now + poll_interval * (backoff_mult as i32));
                    append_trail(
                        home,
                        now,
                        "pr_watch_poll_error",
                        &errored,
                        &err_msg,
                        json!({ "consecutive_errors": errored.consecutive_errors }),
                    );
                }
                let _ = db.upsert_pr_watch(&errored);
                continue;
            }
        };

        let session_info = match host.session_info(wake_session_id).await {
            Ok(info) => info,
            Err(err) => {
                tracing::debug!(
                    session_id = %wake_session_id,
                    host_kind = host.kind(),
                    "pr_watch: session_info failed ({err:#}); proceeding without session metadata"
                );
                None
            }
        };

        let (mut next, outcome) =
            evaluate_snapshot(&watch, &snap, session_info.as_ref(), &extra_bots, now);
        if next.status == PrWatchStatus::Active {
            next.next_poll_at = Some(now + poll_interval);
        }
        apply_outcome(
            home,
            db,
            host,
            wake_session_id,
            &watch,
            next,
            outcome,
            poll_interval,
            now,
            &mut report,
        )
        .await;
    }
    Ok(report)
}

/// Processes one `sai` GitHub webhook JSON payload against all matching active watches in `db`,
/// delivering wakes immediately via `host.wake(...)`.
///
/// Non-check events (`Merged`, `Closed`, `Synchronize`, `ReviewSubmitted`, `CommentCreated`) stay
/// on the zero-`gh` fast path through [`evaluate_webhook_event`]. `CheckCompleted` events fetch
/// the aggregated PR state via `gh.watch_snapshot` and reconcile through [`evaluate_snapshot`] so
/// webhook delivery and [`poll_due_watches`] share one source of truth.
#[allow(clippy::too_many_arguments)]
pub async fn process_webhook(
    home: &Home,
    db: &LocalDb,
    config: &Config,
    host: &dyn InteractiveHost,
    gh: &dyn Gh,
    raw_payload: &Value,
    event_hint: Option<&str>,
    now: Timestamp,
) -> Result<PrPollReport> {
    process_webhook_with_hosts(
        home,
        db,
        config,
        PrWatchHosts::single(host),
        gh,
        raw_payload,
        event_hint,
        now,
    )
    .await
}

/// Processes one `sai` GitHub webhook JSON payload against all matching active watches in `db`,
/// routing each watch to its owning attached [`InteractiveHost`] via
/// [`PrWatchHosts::resolve_for_watch`].
#[allow(clippy::too_many_arguments)]
pub async fn process_webhook_with_hosts(
    home: &Home,
    db: &LocalDb,
    config: &Config,
    hosts: PrWatchHosts<'_>,
    gh: &dyn Gh,
    raw_payload: &Value,
    event_hint: Option<&str>,
    now: Timestamp,
) -> Result<PrPollReport> {
    let mut report = PrPollReport::default();
    let Some(event) = parse_github_webhook(raw_payload, event_hint)? else {
        return Ok(report);
    };
    let poll_interval =
        TimeDelta::seconds(i64::try_from(config.pr_watch_poll_secs().max(10)).unwrap_or(60));
    let extra_bots = config.pr_watch_ignored_bots();
    let matching: Vec<PrWatch> = db
        .list_pr_watches(false)?
        .into_iter()
        .filter(|w| w.pr_url == event.pr_url())
        .collect();

    for watch in matching {
        report.checked += 1;
        let Some((host, wake_session_id)) = hosts.resolve_for_watch(&watch) else {
            record_unmatched_host(
                home,
                db,
                &watch,
                hosts,
                "webhook",
                Some(watch.next_poll_at.map_or(now, |t| t.min(now))),
                now,
            );
            continue;
        };
        let (mut next, outcome) = match &event {
            PrWebhookEvent::CheckCompleted {
                check_name,
                conclusion,
                head_oid,
                ..
            } => {
                let project = resolve_project_dir(&watch, config);
                let snap = match gh.watch_snapshot(&project, &watch.pr_url).await {
                    Ok(snap) => snap,
                    Err(err) => {
                        report.errors += 1;
                        let mut errored = watch.clone();
                        errored.updated_at = now;
                        errored.next_poll_at = Some(watch.next_poll_at.map_or(now, |t| t.min(now)));
                        let err_msg = format!("{err:#}");
                        append_trail(
                            home,
                            now,
                            "pr_watch_webhook_snapshot_error",
                            &errored,
                            &err_msg,
                            json!({
                                "check_name": check_name,
                                "conclusion": conclusion,
                                "head_oid": head_oid,
                                "error": err_msg,
                            }),
                        );
                        let _ = db.upsert_pr_watch(&errored);
                        continue;
                    }
                };
                let session_info = match host.session_info(wake_session_id).await {
                    Ok(info) => info,
                    Err(err) => {
                        tracing::debug!(
                            session_id = %wake_session_id,
                            host_kind = host.kind(),
                            "pr_watch: session_info failed ({err:#}); proceeding without session metadata"
                        );
                        None
                    }
                };
                evaluate_snapshot(&watch, &snap, session_info.as_ref(), &extra_bots, now)
            }
            _ => {
                let session_info = host.session_info(wake_session_id).await.ok().flatten();
                evaluate_webhook_event(&watch, &event, session_info.as_ref(), &extra_bots, now)
            }
        };
        if next.status == PrWatchStatus::Active {
            next.next_poll_at = Some(now + poll_interval);
        }
        apply_outcome(
            home,
            db,
            host,
            wake_session_id,
            &watch,
            next,
            outcome,
            poll_interval,
            now,
            &mut report,
        )
        .await;
    }
    Ok(report)
}

#[allow(clippy::too_many_arguments)]
async fn apply_outcome(
    home: &Home,
    db: &LocalDb,
    host: &dyn InteractiveHost,
    wake_session_id: &str,
    original: &PrWatch,
    mut next: PrWatch,
    outcome: PrWatchOutcome,
    poll_interval: TimeDelta,
    now: Timestamp,
    report: &mut PrPollReport,
) {
    match outcome {
        PrWatchOutcome::NoChange { filtered_bots } => {
            report.filtered_bots += filtered_bots;
            if filtered_bots > 0 {
                append_trail(
                    home,
                    now,
                    "pr_watch_bot_filtered",
                    &next,
                    &format!("filtered {filtered_bots} review-bot comment(s)/review(s)"),
                    json!({ "filtered_bots": filtered_bots }),
                );
            }
            let _ = db.upsert_pr_watch(&next);
        }
        PrWatchOutcome::Paused {
            reason,
            kind,
            filtered_bots,
        } => {
            report.paused += 1;
            report.filtered_bots += filtered_bots;
            append_trail(
                home,
                now,
                kind,
                &next,
                &reason,
                json!({ "filtered_bots": filtered_bots }),
            );
            let _ = db.upsert_pr_watch(&next);
        }
        PrWatchOutcome::Stopped { reason, kind } => {
            report.stopped += 1;
            append_trail(home, now, kind, &next, &reason, json!({}));
            let _ = db.upsert_pr_watch(&next);
        }
        PrWatchOutcome::Wake {
            message,
            urgent,
            consumed_cycle,
            terminal_reason,
            filtered_bots,
            event_kind,
        } => {
            report.filtered_bots += filtered_bots;
            next.host_kind = Some(host.kind().to_owned());
            match host.wake(wake_session_id, &message, urgent).await {
                Ok(()) => {
                    report.woken += 1;
                    if terminal_reason.is_some() {
                        report.stopped += 1;
                    }
                    append_trail(
                        home,
                        now,
                        "pr_watch_woken",
                        &next,
                        &format!("woke {} via {}: {event_kind}", next.session_id, host.kind()),
                        json!({
                            "event_kind": event_kind,
                            "urgent": urgent,
                            "consumed_cycle": consumed_cycle,
                            "terminal_reason": terminal_reason,
                            "filtered_bots": filtered_bots,
                        }),
                    );
                    let _ = db.upsert_pr_watch(&next);
                }
                Err(err) => {
                    report.errors += 1;
                    // Do NOT advance watermarks/cycles when wake delivery fails; retry on next poll.
                    let mut retry = original.clone();
                    retry.consecutive_errors = retry.consecutive_errors.saturating_add(1);
                    retry.updated_at = now;
                    let err_msg = format!("{err:#}");
                    if retry.consecutive_errors >= PR_WATCH_ERROR_LIMIT {
                        let reason = format!(
                            "wake_error_limit: {} consecutive wake failures (last: {err_msg})",
                            retry.consecutive_errors
                        );
                        retry.status = PrWatchStatus::Paused;
                        retry.pause_reason = Some(reason.clone());
                        retry.next_poll_at = None;
                        report.paused += 1;
                        append_trail(
                            home,
                            now,
                            "pr_watch_wake_error_paused",
                            &retry,
                            &reason,
                            json!({ "error": err_msg, "event_kind": event_kind }),
                        );
                    } else {
                        retry.next_poll_at = Some(now + poll_interval);
                        append_trail(
                            home,
                            now,
                            "pr_watch_wake_failed",
                            &retry,
                            &err_msg,
                            json!({ "event_kind": event_kind, "consecutive_errors": retry.consecutive_errors }),
                        );
                    }
                    let _ = db.upsert_pr_watch(&retry);
                }
            }
        }
    }
}

/// Checks if a local checkout `dir` looks like a git repository (used by CLI defaults).
pub fn dir_if_exists(path: Option<&Path>) -> Option<PathBuf> {
    path.filter(|p| p.is_dir()).map(Path::to_path_buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, Utc};

    fn ts(s: &str) -> Timestamp {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    fn sample_snapshot(pr_url: &str, head_oid: &str) -> PrWatchSnapshot {
        PrWatchSnapshot::from_pull_request(PullRequest {
            url: pr_url.to_owned(),
            state: PrState::Open,
            draft: false,
            base_ref: "main".to_owned(),
            head_ref: "feat/overflow".to_owned(),
            head_oid: head_oid.to_owned(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Pending,
            passed_checks: Vec::new(),
            billing_refused_checks: Vec::new(),
        })
    }

    #[test]
    fn seen_review_ids_overflow_with_mixed_bot_and_human_items_never_rewakes() {
        let pr_url = "https://github.com/syz51/agent-board/pull/901";
        let base_time = ts("2026-12-28T00:00:00Z");
        let total = SEEN_REVIEW_IDS_MAX + 60;
        let mut snap = sample_snapshot(pr_url, "1111222233334444555566667777888899990000");

        // Populate > SEEN_REVIEW_IDS_MAX mixed bot and human reviews + comments, with early
        // human items carrying lexicographically small IDs that BTreeSet eviction would drop.
        for i in 0..total {
            let at = (base_time + TimeDelta::seconds(i as i64)).to_rfc3339();
            let is_human = i % 5 == 0;
            if i % 2 == 0 {
                snap.reviews.push(PrReviewItem {
                    id: if is_human {
                        format!("0000-human-review-{i:04}")
                    } else {
                        format!("zzzz-bot-review-{i:04}")
                    },
                    author_login: if is_human {
                        "alice".to_owned()
                    } else {
                        "coderabbitai[bot]".to_owned()
                    },
                    author_is_bot: !is_human,
                    state: "COMMENTED".to_owned(),
                    body: format!("review body {i}"),
                    submitted_at: Some(at),
                });
            } else {
                snap.comments.push(PrCommentItem {
                    id: if is_human {
                        format!("0000-human-comment-{i:04}")
                    } else {
                        format!("zzzz-bot-comment-{i:04}")
                    },
                    author_login: if is_human {
                        "bob".to_owned()
                    } else {
                        "github-actions[bot]".to_owned()
                    },
                    author_is_bot: !is_human,
                    body: format!("comment body {i}"),
                    created_at: Some(at),
                });
            }
        }

        let created_at = base_time + TimeDelta::seconds(total as i64 + 10);
        let mut watch = PrWatch::new(
            pr_url,
            "sess-overflow",
            Some("orca".into()),
            None,
            None,
            3,
            Vec::new(),
            created_at,
        )
        .unwrap();
        watch.seed_baseline(&snap, None);

        assert_eq!(watch.seen_review_ids.len(), SEEN_REVIEW_IDS_MAX);
        assert_eq!(
            watch.seen_review_watermark_at,
            Some(base_time + TimeDelta::seconds((total - SEEN_REVIEW_IDS_MAX - 1) as i64))
        );

        // Repeated polls on the unchanged >200-item snapshot must never re-wake.
        let mut current = watch;
        for poll in 1..=3 {
            let poll_at = created_at + TimeDelta::minutes(poll);
            let (next, outcome) = evaluate_snapshot(&current, &snap, None, &[], poll_at);
            assert_eq!(
                outcome,
                PrWatchOutcome::NoChange { filtered_bots: 0 },
                "poll {poll} must not re-wake on evicted historical items"
            );
            assert_eq!(next.seen_review_ids.len(), SEEN_REVIEW_IDS_MAX);
            current = next;
        }

        // A brand-new human review whose ID sorts lexicographically BEFORE every retained ID
        // must wake exactly once and stay retained across subsequent polls.
        let new_review_at = created_at + TimeDelta::minutes(4);
        snap.reviews.push(PrReviewItem {
            id: "0000-0000-brand-new-human".to_owned(),
            author_login: "carol".to_owned(),
            author_is_bot: false,
            state: "CHANGES_REQUESTED".to_owned(),
            body: "Please tighten this edge case".to_owned(),
            submitted_at: Some(new_review_at.to_rfc3339()),
        });
        let (after_new, outcome) = evaluate_snapshot(
            &current,
            &snap,
            None,
            &[],
            new_review_at + TimeDelta::seconds(5),
        );
        match outcome {
            PrWatchOutcome::Wake {
                message,
                urgent,
                event_kind,
                ..
            } => {
                assert!(urgent);
                assert_eq!(event_kind, "review");
                assert!(message.contains("CHANGES_REQUESTED by @carol"), "{message}");
                assert!(
                    message.contains("Please tighten this edge case"),
                    "{message}"
                );
            }
            other => panic!("expected Wake for new human review, got {other:?}"),
        }
        assert!(
            after_new
                .seen_review_ids
                .iter()
                .any(|id| id == "0000-0000-brand-new-human"),
            "newly inserted ID must not be evicted just for sorting lexicographically first"
        );
        assert_eq!(after_new.seen_review_ids.len(), SEEN_REVIEW_IDS_MAX);

        // Subsequent polls with the new review still present must not re-wake.
        let (after_poll_again, outcome_again) = evaluate_snapshot(
            &after_new,
            &snap,
            None,
            &[],
            new_review_at + TimeDelta::minutes(1),
        );
        assert_eq!(outcome_again, PrWatchOutcome::NoChange { filtered_bots: 0 });

        // Adding a new bot comment advances eviction without re-waking any older human item.
        let bot_at = new_review_at + TimeDelta::minutes(2);
        snap.comments.push(PrCommentItem {
            id: "0000-0000-brand-new-bot".to_owned(),
            author_login: "codecov[bot]".to_owned(),
            author_is_bot: true,
            body: "Coverage 99%".to_owned(),
            created_at: Some(bot_at.to_rfc3339()),
        });
        let (after_bot, bot_outcome) = evaluate_snapshot(
            &after_poll_again,
            &snap,
            None,
            &[],
            bot_at + TimeDelta::seconds(5),
        );
        assert_eq!(bot_outcome, PrWatchOutcome::NoChange { filtered_bots: 1 });
        let (_, quiet_outcome) =
            evaluate_snapshot(&after_bot, &snap, None, &[], bot_at + TimeDelta::minutes(1));
        assert_eq!(quiet_outcome, PrWatchOutcome::NoChange { filtered_bots: 0 });
    }

    #[test]
    fn seen_review_ids_overflow_without_seed_baseline_never_rewakes_history() {
        let pr_url = "https://github.com/syz51/agent-board/pull/902";
        let base_time = ts("2026-12-28T01:00:00Z");
        let total_hist = SEEN_REVIEW_IDS_MAX + 35;
        let created_at = base_time + TimeDelta::seconds(total_hist as i64 + 60);
        let mut snap = sample_snapshot(pr_url, "aaaa111122223333444455556666777788889999");

        for i in 0..total_hist {
            let at = (base_time + TimeDelta::seconds(i as i64)).to_rfc3339();
            let is_human = i % 3 == 0;
            snap.comments.push(PrCommentItem {
                id: format!("hist-{i:04}"),
                author_login: if is_human {
                    "dave".to_owned()
                } else {
                    "vercel[bot]".to_owned()
                },
                author_is_bot: !is_human,
                body: format!("old comment {i}"),
                created_at: Some(at),
            });
        }
        // One genuinely new comment posted after watch registration.
        let fresh_at = created_at + TimeDelta::seconds(15);
        snap.comments.push(PrCommentItem {
            id: "0000-fresh-human".to_owned(),
            author_login: "eve".to_owned(),
            author_is_bot: false,
            body: "Fresh feedback".to_owned(),
            created_at: Some(fresh_at.to_rfc3339()),
        });

        // Watch created with no_initial_fetch (first_observation == true on poll 1).
        let watch = PrWatch::new(
            pr_url,
            "sess-no-seed",
            Some("orca".into()),
            None,
            None,
            3,
            Vec::new(),
            created_at,
        )
        .unwrap();

        let (after_first, first_outcome) =
            evaluate_snapshot(&watch, &snap, None, &[], fresh_at + TimeDelta::seconds(5));
        match first_outcome {
            PrWatchOutcome::Wake { message, .. } => {
                assert!(message.contains("comment by @eve"), "{message}");
                assert!(!message.contains("old comment"), "{message}");
            }
            other => panic!("expected Wake for fresh comment only, got {other:?}"),
        }
        assert_eq!(after_first.seen_review_ids.len(), SEEN_REVIEW_IDS_MAX);
        assert!(after_first.seen_review_watermark_at.is_some());

        // Second poll (first_observation == false) must not re-wake any evicted historical item.
        let (_, second_outcome) = evaluate_snapshot(
            &after_first,
            &snap,
            None,
            &[],
            fresh_at + TimeDelta::minutes(1),
        );
        assert_eq!(
            second_outcome,
            PrWatchOutcome::NoChange { filtered_bots: 0 }
        );
    }

    #[test]
    fn webhook_preserves_out_of_order_delivery_and_suppresses_evicted_redelivery() {
        let pr_url = "https://github.com/syz51/agent-board/pull/903";
        let t0 = ts("2026-12-28T02:00:00Z");
        let mut watch = PrWatch::new(
            pr_url,
            "sess-webhook",
            Some("t3".into()),
            None,
            None,
            3,
            Vec::new(),
            t0,
        )
        .unwrap();
        watch.last_pr_state = Some("open".into());

        // When under capacity, a webhook arriving 2s after a slightly newer webhook must still
        // wake (eviction watermark stays None until an item is actually evicted).
        let newer = PrWebhookEvent::CommentCreated {
            pr_url: pr_url.to_owned(),
            comment: PrCommentItem {
                id: "c-newer".to_owned(),
                author_login: "alice".to_owned(),
                author_is_bot: false,
                body: "second comment".to_owned(),
                created_at: Some((t0 + TimeDelta::seconds(10)).to_rfc3339()),
            },
        };
        let (w1, o1) =
            evaluate_webhook_event(&watch, &newer, None, &[], t0 + TimeDelta::seconds(11));
        assert!(matches!(o1, PrWatchOutcome::Wake { .. }));
        assert_eq!(w1.seen_review_watermark_at, None);

        let slightly_older = PrWebhookEvent::CommentCreated {
            pr_url: pr_url.to_owned(),
            comment: PrCommentItem {
                id: "c-older".to_owned(),
                author_login: "bob".to_owned(),
                author_is_bot: false,
                body: "first comment delayed".to_owned(),
                created_at: Some((t0 + TimeDelta::seconds(8)).to_rfc3339()),
            },
        };
        let (mut w2, o2) =
            evaluate_webhook_event(&w1, &slightly_older, None, &[], t0 + TimeDelta::seconds(12));
        assert!(
            matches!(o2, PrWatchOutcome::Wake { .. }),
            "out-of-order recent webhook must not be dropped when nothing has been evicted"
        );

        // Push past SEEN_REVIEW_IDS_MAX so c-older is evicted and covered by the watermark.
        for i in 0..SEEN_REVIEW_IDS_MAX {
            let at = t0 + TimeDelta::seconds(20 + i as i64);
            w2.record_seen_activity(&format!("filler-{i:04}"), Some(at));
        }
        assert!(w2.seen_review_watermark_at.is_some());
        assert!(!w2.seen_review_ids.iter().any(|id| id == "c-older"));

        // A redelivered webhook for evicted c-older must be suppressed.
        let (_, redelivered) =
            evaluate_webhook_event(&w2, &slightly_older, None, &[], t0 + TimeDelta::minutes(10));
        assert_eq!(redelivered, PrWatchOutcome::NoChange { filtered_bots: 0 });
    }

    #[test]
    fn legacy_pr_watch_json_deserializes_and_backfills_timestamps() {
        let pr_url = "https://github.com/syz51/agent-board/pull/904";
        let base_time = ts("2026-12-28T03:00:00Z");
        let legacy_ids: Vec<String> = (0..SEEN_REVIEW_IDS_MAX)
            .map(|i| format!("legacy-{i:04}"))
            .collect();
        let legacy_json = json!({
            "pr_url": pr_url,
            "session_id": "sess-legacy",
            "status": "active",
            "max_cycles": 3,
            "last_pr_state": "open",
            "last_checks_sig": "pending",
            "last_merge_state": "clean",
            "last_review_decision": "none",
            "seen_review_ids": legacy_ids,
            "created_at": base_time,
            "updated_at": base_time,
        });
        let legacy_watch: PrWatch = serde_json::from_value(legacy_json).unwrap();
        assert_eq!(legacy_watch.seen_review_ids.len(), SEEN_REVIEW_IDS_MAX);
        assert!(legacy_watch.seen_review_timestamps.is_empty());
        assert_eq!(legacy_watch.seen_review_watermark_at, None);

        // A new webhook arriving before any poll must evict FIFO (legacy-0000), not the new ID.
        let hook_at = base_time + TimeDelta::minutes(10);
        let hook = PrWebhookEvent::CommentCreated {
            pr_url: pr_url.to_owned(),
            comment: PrCommentItem {
                id: "0000-new-webhook".to_owned(),
                author_login: "alice".to_owned(),
                author_is_bot: false,
                body: "New note".to_owned(),
                created_at: Some(hook_at.to_rfc3339()),
            },
        };
        let (after_hook, hook_outcome) =
            evaluate_webhook_event(&legacy_watch, &hook, None, &[], hook_at);
        assert!(matches!(hook_outcome, PrWatchOutcome::Wake { .. }));
        assert!(
            after_hook
                .seen_review_ids
                .iter()
                .any(|id| id == "0000-new-webhook")
        );
        assert!(
            !after_hook
                .seen_review_ids
                .iter()
                .any(|id| id == "legacy-0000")
        );
        assert_eq!(after_hook.seen_review_watermark_at, None);

        // Next poll backfills timestamps for retained legacy IDs so future evictions advance the
        // chronological watermark.
        let mut snap = sample_snapshot(pr_url, "bbbb111122223333444455556666777788889999");
        for i in 1..SEEN_REVIEW_IDS_MAX {
            snap.comments.push(PrCommentItem {
                id: format!("legacy-{i:04}"),
                author_login: "coderabbitai[bot]".to_owned(),
                author_is_bot: true,
                body: format!("bot {i}"),
                created_at: Some((base_time + TimeDelta::seconds(i as i64)).to_rfc3339()),
            });
        }
        snap.comments.push(PrCommentItem {
            id: "0000-new-webhook".to_owned(),
            author_login: "alice".to_owned(),
            author_is_bot: false,
            body: "New note".to_owned(),
            created_at: Some(hook_at.to_rfc3339()),
        });
        snap.comments.push(PrCommentItem {
            id: "0000-after-backfill".to_owned(),
            author_login: "codecov[bot]".to_owned(),
            author_is_bot: true,
            body: "bot coverage".to_owned(),
            created_at: Some((hook_at + TimeDelta::seconds(30)).to_rfc3339()),
        });

        let (after_poll, poll_outcome) = evaluate_snapshot(
            &after_hook,
            &snap,
            None,
            &[],
            hook_at + TimeDelta::minutes(1),
        );
        assert_eq!(poll_outcome, PrWatchOutcome::NoChange { filtered_bots: 1 });
        assert_eq!(
            after_poll.seen_review_watermark_at,
            Some(base_time + TimeDelta::seconds(1)),
            "after backfilling legacy timestamps, eviction must advance the watermark to legacy-0001"
        );
        assert!(
            after_poll
                .seen_review_ids
                .iter()
                .any(|id| id == "0000-new-webhook")
        );
        assert!(
            after_poll
                .seen_review_ids
                .iter()
                .any(|id| id == "0000-after-backfill")
        );
    }

    #[test]
    fn untimestamped_items_evict_fifo_instead_of_lexicographically() {
        let pr_url = "https://github.com/syz51/agent-board/pull/905";
        let t0 = ts("2026-12-28T04:00:00Z");
        let mut watch = PrWatch::new(
            pr_url,
            "sess-fifo",
            Some("orca".into()),
            None,
            None,
            3,
            Vec::new(),
            t0,
        )
        .unwrap();
        for i in 0..SEEN_REVIEW_IDS_MAX {
            watch.record_seen_activity(&format!("z-item-{i:04}"), None);
        }
        watch.record_seen_activity("0000-newest", None);

        assert_eq!(watch.seen_review_ids.len(), SEEN_REVIEW_IDS_MAX);
        assert!(!watch.seen_review_ids.iter().any(|id| id == "z-item-0000"));
        assert!(watch.seen_review_ids.iter().any(|id| id == "0000-newest"));
    }
}
