//! Provider usage polling, pace limits, and quota hold checks.

use super::*;

impl Daemon {
    /// Whether the usage holds `slug` from new work at `now`: a window of a fresh reading
    /// is at or above the board's `usage_stop_at`, or (unless the board is exempt from the
    /// weekly reserve) the weekly pace is 0.
    pub fn usage_holds(&self, slug: &BoardSlug, now: Timestamp) -> bool {
        let (Some(board), Some(usage)) = (self.boards.get(slug), &self.usage) else {
            return false;
        };
        usage.over(board.usage_stop_at, now).is_some()
            || (!board.reserve_exempt && usage.pace_limit(board.parallel_tasks.max(1), now) == 0)
    }

    /// Whether a hard usage limit holds `slug` at `now`: `usage_stop_at` or (unless the
    /// board is exempt from the weekly reserve) the weekly reserve's hard line
    /// (`100 - reserve`). Review judges skip the soft daily pace hold (ask #203 /
    /// agent-board-618), but these hard limits still hold them.
    pub fn usage_holds_hard(&self, slug: &BoardSlug, now: Timestamp) -> bool {
        let (Some(board), Some(usage)) = (self.boards.get(slug), &self.usage) else {
            return false;
        };
        usage.over(board.usage_stop_at, now).is_some()
            || (!board.reserve_exempt && usage.hard_line_reached(now))
    }

    /// How many of `board`'s slots the weekly pace leaves at `now`.
    pub(super) fn pace_limit_for(&self, board: &Board, now: Timestamp) -> u32 {
        let slots = board.parallel_tasks.max(1);
        if board.reserve_exempt {
            return slots;
        }
        self.usage
            .as_ref()
            .map_or(slots, |u| u.pace_limit(slots, now))
    }

    /// How long after its last reading the daemon reads the usage endpoint again: every
    /// minute near a pace line or while waiting to anchor a newly crossed pace day, unless
    /// the endpoint refused a reading in the last 30 minutes; else every 5 minutes.
    pub(super) fn usage_poll_every(&self, now: Timestamp) -> TimeDelta {
        let refused = self
            .usage_refused
            .is_some_and(|at| now - at < USAGE_REFUSED_BACKOFF);
        let near = self.usage.as_ref().is_some_and(|u| u.near_line(now));
        let crossed_day = self.usage.as_ref().is_some_and(|u| {
            u.fresh(now)
                && u.pace.is_some_and(|p| now >= p.next_day())
                && u.seven_day
                    .and_then(|w| w.resets_at)
                    .is_none_or(|r| r > now)
        });
        if (near || crossed_day) && !refused {
            USAGE_POLL_NEAR
        } else {
            USAGE_POLL_EVERY
        }
    }

    /// Writes a Trail Rule record and backs off `antigravity -p /usage` probes exponentially
    /// (`USAGE_POLL_EVERY` -> `ANTIGRAVITY_USAGE_BACKOFF_MAX`, i.e. 5m -> 10m -> 20m -> 30m)
    /// when the CLI is unauthenticated, times out, or fails (`agent-board-825`).
    pub(super) fn record_antigravity_usage_backoff(
        &mut self,
        bin: &Path,
        detail: &str,
        now: Timestamp,
    ) {
        let attempts = self.antigravity_usage_failures.saturating_add(1);
        let shift = attempts.saturating_sub(1).min(4);
        let delay = (USAGE_POLL_EVERY * (1i32 << shift)).min(ANTIGRAVITY_USAGE_BACKOFF_MAX);
        let until = now + delay;
        let cause = format!(
            "antigravity usage CLI ({}) failed or unauthenticated; backing off usage probe on {} \
             for {}s until {} (attempt {attempts}): {detail}",
            bin.display(),
            self.ctx.device,
            delay.num_seconds(),
            until.to_rfc3339(),
        );
        // Record before acting (Trail Rule).
        let _ = self.record_drop(
            "antigravity_usage_backoff",
            None,
            None,
            None,
            &cause,
            serde_json::json!({
                "bin": bin,
                "backoff_secs": delay.num_seconds(),
                "backoff_until": until,
                "attempts": attempts,
                "error": detail,
            }),
            now,
        );
        self.antigravity_usage_failures = attempts;
        self.usage_retry_at = Some(until);
        tracing::warn!("{cause}");
    }

    /// Takes a new usage reading and reports it to the server: for ClaudeCode, T3 Code's
    /// snapshot while one is new enough and can follow the reading known here
    /// ([`crate::usage::follows`]), else the endpoint when [`Self::usage_poll_every`] has
    /// passed (with [`USAGE_CHECK_EVERY`] while snapshots stand in unless near a line); for
    /// Antigravity, the official `agy`/`antigravity -p /usage --output-format json` CLI on
    /// the same poll cadence (deduped across devices when a known server reading is already
    /// fresh within the interval), falling back to any fresh legacy snapshot file when no CLI
    /// binary is available. With no new reading, takes the newest any device reported. A
    /// failure keeps the last reading; once stale, only a measured weekly pace breach holds
    /// monotonically until the next pace day or weekly reset.
    pub(super) async fn refresh_usage(&mut self, now: Timestamp) {
        let mut reading = None;
        let mut report_provider: Option<&'static str> = None;
        let own_known_owned = (!self.usage_from_fallback)
            .then(|| self.usage.clone())
            .flatten();
        let own_known = own_known_owned.as_ref();
        if let UsageSource::ClaudeCode {
            url,
            credentials,
            snapshots,
        } = &self.usage_source
        {
            report_provider = Some(board_proto::LEGACY_USAGE_PROVIDER);
            let every = self.usage_poll_every(now);
            let snapshot = crate::usage::read_snapshots(snapshots, now)
                .await
                .into_iter()
                .filter(|s| now - s.read_at < every + USAGE_SNAPSHOT_SLACK)
                .filter(|s| own_known.is_none_or(|known| crate::usage::follows(s, known)))
                .max_by_key(|s| s.read_at);
            let wait = if snapshot.is_some() && every > USAGE_POLL_NEAR {
                USAGE_CHECK_EVERY
            } else {
                every
            };
            let waited = self.usage_polled.is_none_or(|at| now - at >= wait);
            let due = match self.usage_retry_at {
                // The endpoint's own wait replaces the usual one, but a reading that
                // stands in still saves the call.
                Some(at) => now >= at && (snapshot.is_none() || waited),
                None => waited,
            };
            if due {
                self.usage_polled = Some(now);
                self.usage_retry_at = None;
                match crate::usage::read(url, credentials, now).await {
                    Ok(Some(report)) => reading = Some(report),
                    Ok(None) => tracing::debug!(
                        "usage: Claude Code is not signed in here or its token has expired"
                    ),
                    Err(err) => {
                        if let Some(refused) = err.downcast_ref::<crate::usage::Refused>() {
                            self.usage_refused = Some(now);
                            self.usage_retry_at = refused.retry_after.map(|wait| {
                                let wait = TimeDelta::from_std(wait).unwrap_or(USAGE_RETRY_MAX);
                                now + wait.clamp(USAGE_POLL_NEAR, USAGE_RETRY_MAX)
                            });
                        }
                        tracing::warn!("reading the usage: {err:#}");
                    }
                }
            }
            // The endpoint's reading is the newer one; T3 Code's is news only once, also
            // when its report fails and the server's older reading comes back.
            if reading.is_none()
                && let Some(snapshot) = snapshot.filter(|s| {
                    self.usage_snapshot_at.is_none_or(|at| s.read_at > at)
                        && own_known.is_none_or(|k| s.read_at > k.read_at)
                })
            {
                self.usage_snapshot_at = Some(snapshot.read_at);
                reading = Some(snapshot);
            }
        } else if let UsageSource::Antigravity { cli_bin, snapshots } = &self.usage_source {
            report_provider = Some("antigravity");
            if let Some(bin) = cli_bin.clone() {
                let every = self.usage_poll_every(now);
                let waited = self.usage_polled.is_none_or(|at| now - at >= every);
                // Avoid redundant CLI invocations when another device (or a recent read)
                // already reported a fresh reading within this poll interval, while this
                // device is draining, or while the `acp` runner is already known
                // unauthenticated on this device.
                let fresh_known = own_known.is_some_and(|k| now - k.read_at < every);
                let acp_auth_backed_off = self.runner_auth_backoffs.is_backed_off("acp", now);
                let draining = self.device_draining(now);
                if draining {
                    tracing::debug!(
                        "usage: skipping local Antigravity CLI probe ({}) while device {} is draining",
                        bin.display(),
                        self.ctx.device,
                    );
                }
                let due = !draining
                    && !acp_auth_backed_off
                    && match self.usage_retry_at {
                        Some(at) => now >= at && !fresh_known,
                        None => waited && !fresh_known,
                    };
                if due {
                    self.usage_polled = Some(now);
                    self.usage_retry_at = None;
                    match crate::usage::read_antigravity_cli_with_timeout(
                        &bin,
                        now,
                        self.antigravity_cli_timeout,
                    )
                    .await
                    {
                        Ok(Some(report)) => {
                            self.antigravity_usage_failures = 0;
                            reading = Some(report);
                        }
                        Ok(None) => {
                            self.record_antigravity_usage_backoff(
                                &bin,
                                "Antigravity CLI is not signed in here (or attempted interactive OAuth)",
                                now,
                            );
                        }
                        Err(err) => {
                            self.record_antigravity_usage_backoff(&bin, &format!("{err:#}"), now);
                        }
                    }
                }
            } else {
                let snapshot = crate::usage::read_snapshots(snapshots, now)
                    .await
                    .into_iter()
                    .filter(|s| {
                        now - s.read_at <= TimeDelta::minutes(board_proto::USAGE_FRESH_MINUTES)
                    })
                    .filter(|s| own_known.is_none_or(|known| crate::usage::follows(s, known)))
                    .max_by_key(|s| s.read_at);
                if let Some(snapshot) = snapshot.filter(|s| {
                    self.usage_snapshot_at.is_none_or(|at| s.read_at > at)
                        && own_known.is_none_or(|k| s.read_at > k.read_at)
                }) {
                    self.usage_snapshot_at = Some(snapshot.read_at);
                    reading = Some(snapshot);
                }
            }
        }
        let bucket_ref = self.ctx.config.quota_bucket();
        let is_legacy_bucket = bucket_ref.provider == board_proto::LEGACY_USAGE_PROVIDER
            && bucket_ref.account == board_proto::LEGACY_USAGE_ACCOUNT;
        let mut reported = None;
        if let (Some(report), Some(provider)) = (reading, report_provider) {
            let res = if self.usage_buckets_unsupported {
                if provider == board_proto::LEGACY_USAGE_PROVIDER {
                    self.client().report_usage(&report).await
                } else {
                    Err(anyhow::anyhow!(
                        "server does not support per-provider usage buckets for {provider}"
                    ))
                }
            } else {
                let bucket_req = board_proto::PutUsageBucket::from(report.clone());
                match self
                    .client()
                    .put_usage_bucket(provider, &bucket_ref.account, &bucket_req)
                    .await
                {
                    Ok(bucket) => Ok(bucket.as_usage().unwrap_or_else(|| Usage {
                        five_hour: report.five_hour,
                        seven_day: report.seven_day,
                        read_at: report.read_at,
                        device: self.ctx.device.clone(),
                        pace: own_known.and_then(|u| u.pace),
                        reserve_until: own_known.and_then(|u| u.reserve_until),
                        reserve_prev: own_known.and_then(|u| u.reserve_prev),
                    })),
                    Err(err) if is_heartbeat_unsupported(&err) => {
                        self.usage_buckets_unsupported = true;
                        self.client().report_usage(&report).await
                    }
                    Err(err) => Err(err),
                }
            };
            let usage = match res {
                Ok(usage) => usage,
                Err(err) => {
                    tracing::warn!("reporting the usage: {err:#}");
                    // The server is likely unreachable too: act on the local reading.
                    Usage {
                        five_hour: report.five_hour,
                        seven_day: report.seven_day,
                        read_at: report.read_at,
                        device: self.ctx.device.clone(),
                        // The server computes the pace: keep the last one it gave, so
                        // a failed report does not lift its hold.
                        pace: own_known.and_then(|u| u.pace),
                        reserve_until: own_known.and_then(|u| u.reserve_until),
                        reserve_prev: own_known.and_then(|u| u.reserve_prev),
                    }
                }
            };
            if provider == bucket_ref.provider {
                reported = Some(usage);
            }
        }
        match reported {
            Some(usage) => {
                self.usage = Some(usage);
                self.usage_from_fallback = false;
            }
            None if is_legacy_bucket || self.usage_buckets_unsupported => {
                match self.client().usage().await {
                    Ok(Some(usage)) => {
                        self.usage = Some(usage);
                        self.usage_from_fallback = !is_legacy_bucket;
                    }
                    Ok(None) => {}
                    Err(err) => tracing::debug!("reading the usage from the server: {err:#}"),
                }
            }
            None => match self.client().list_usage_buckets().await {
                Ok(buckets) => {
                    if let Some(usage) = buckets
                        .iter()
                        .find(|b| {
                            b.provider == bucket_ref.provider && b.account == bucket_ref.account
                        })
                        .and_then(|b| b.as_usage())
                    {
                        self.usage = Some(usage);
                        self.usage_from_fallback = false;
                    } else if let Some(usage) = buckets
                        .iter()
                        .find(|b| {
                            b.provider == board_proto::LEGACY_USAGE_PROVIDER
                                && b.account == board_proto::LEGACY_USAGE_ACCOUNT
                        })
                        .and_then(|b| b.as_usage())
                    {
                        self.usage = Some(usage);
                        self.usage_from_fallback = true;
                    }
                }
                Err(err) if is_heartbeat_unsupported(&err) => {
                    self.usage_buckets_unsupported = true;
                    match self.client().usage().await {
                        Ok(Some(usage)) => {
                            self.usage = Some(usage);
                            self.usage_from_fallback = !is_legacy_bucket;
                        }
                        Ok(None) => {}
                        Err(err) => tracing::debug!("reading the usage from the server: {err:#}"),
                    }
                }
                Err(err) => tracing::debug!("reading usage buckets from the server: {err:#}"),
            },
        }
    }

    /// Evaluates due active Layer-4 PR watches stored in `daemon.db` via `self.gh` and wakes
    /// their owning interactive sessions on the matching attached [`InteractiveHost`] (primary
    /// `self.interactive_host` or `self.extra_interactive_hosts`, skipping `"none"`).
    pub async fn poll_pr_watches(
        &mut self,
        now: Timestamp,
    ) -> Result<crate::pr_watch::PrPollReport> {
        if !self.ctx.config.pr_watch_enabled() {
            return Ok(crate::pr_watch::PrPollReport::default());
        }
        if !self.has_reconcile_interactive_hosts() {
            return Ok(crate::pr_watch::PrPollReport::default());
        }
        let primary = self.interactive_host.clone();
        let extras = self.extra_interactive_hosts.clone();
        let extra_refs: Vec<&dyn InteractiveHost> = extras.iter().map(Arc::as_ref).collect();
        let hosts = crate::pr_watch::PrWatchHosts::new(primary.as_deref(), &extra_refs);
        crate::pr_watch::poll_due_watches_with_hosts(
            &self.ctx.home,
            &self.db,
            &self.ctx.config,
            hosts,
            self.gh.as_ref(),
            None,
            now,
        )
        .await
    }

    /// Observes the latest `usage` reading for quota window resets and nudges any rate-limited
    /// local interactive sessions across all attached non-noop interactive hosts (primary +
    /// `extra_interactive_hosts`) via `InteractiveHost::wake`.
    pub async fn check_quota_auto_resume(
        &mut self,
        now: Timestamp,
    ) -> Result<crate::quota_resume::QuotaResumeReport> {
        let refresh_event = self.quota_watcher.observe(self.usage.as_ref(), now);
        if !self.ctx.config.auto_resume_limited_sessions() {
            return Ok(crate::quota_resume::QuotaResumeReport::default());
        }
        let attached_hosts = self.reconcile_interactive_hosts_map();
        if attached_hosts.is_empty() {
            return Ok(crate::quota_resume::QuotaResumeReport::default());
        }
        let quota_still_full = self.usage.as_ref().and_then(|u| u.over(100, now)).is_some();
        // Query paused agents, plus ended agents that still hold a preserved `paused_until`
        // whenever quota is not currently 100% full (so daemon restarts, clock skew, or
        // transient wake errors never permanently skip ended rate-limited sessions).
        let mut candidates = match self
            .client()
            .agents_with_state(None, Some(AgentState::Paused))
            .await
        {
            Ok(list) => list,
            Err(err) => {
                tracing::debug!("listing paused agents for quota auto-resume: {err:#}");
                return Ok(crate::quota_resume::QuotaResumeReport::default());
            }
        };
        if !quota_still_full {
            match self
                .client()
                .agents_filtered(None, Some(AgentState::Ended), Some(true))
                .await
            {
                Ok(ended) => {
                    // Keep the client-side `paused_until.is_some()` filter for compatibility
                    // with older servers that ignore the additive `has_paused_until` parameter.
                    candidates.extend(ended.into_iter().filter(|a| a.paused_until.is_some()));
                }
                Err(err) => {
                    tracing::debug!("listing paused-ended agents for quota auto-resume: {err:#}");
                }
            }
        }
        if candidates.is_empty() {
            return Ok(crate::quota_resume::QuotaResumeReport::default());
        }

        let managed_ids: BTreeSet<AgentId> = candidates
            .iter()
            .filter(|a| self.is_tracked_managed_agent(&a.id))
            .map(|a| a.id.clone())
            .collect();

        let mut report = crate::quota_resume::QuotaResumeReport::default();
        for host in attached_hosts.into_values() {
            let (host_report, resumed) = crate::quota_resume::auto_resume_limited_sessions(
                &self.ctx.home,
                &self.db,
                host.as_ref(),
                &self.ctx.device,
                &candidates,
                self.usage.as_ref(),
                refresh_event.as_ref(),
                |id| managed_ids.contains(id),
                now,
            )
            .await?;
            report.merge(&host_report);

            for item in resumed {
                tracing::info!(
                    "quota auto-resume nudged {} via {}: {}",
                    item.agent_id,
                    host.kind(),
                    item.reason
                );
                let update = board_proto::AgentStateUpdate {
                    state: AgentState::Idle,
                    paused_until: None,
                    said: None,
                    token_usage: None,
                    stop: None,
                };
                if let Err(err) = self
                    .client()
                    .with_agent(Some(item.agent_id.clone()))
                    .set_state(&item.agent_id, &update)
                    .await
                {
                    tracing::debug!(
                        "clearing paused_until on resumed agent {}: {err:#}",
                        item.agent_id
                    );
                }
            }
        }
        Ok(report)
    }
}
