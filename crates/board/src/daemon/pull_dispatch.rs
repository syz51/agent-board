//! Pull-dispatch claiming, deterministic merge/housekeeping execution, and run settlement.

use super::*;

/// Headroom reserved inside `reconcile_budget` to cancel a stalled pre-spawn run and
/// finish `reconcile_pull` housekeeping before `reconcile_logged` drops the future.
const SPAWN_CLEANUP_MARGIN: Duration = Duration::from_secs(5);

/// Completion summary returned by a background deterministic `after-merge-deploy` task.
#[derive(Debug, Clone)]
pub(super) struct BgMergeResult {
    pub(super) local_state: LocalRunState,
    pub(super) check_self_restart: bool,
    pub(super) pending_sync: Option<PendingTerminalSync>,
    pub(super) gh_auth_error: Option<String>,
}

/// One active background deterministic `after-merge-deploy` run tracked in memory until
/// [`Daemon::renew_runs`] reaps its finished handle.
pub(super) struct BgMergeEntry {
    pub(super) task_id: TaskId,
    pub(super) cost_units: u32,
    pub(super) handle: tokio::task::JoinHandle<BgMergeResult>,
}

/// Deferred terminal `PATCH /v1/runs/{id}` stored inside `local_runs.meta_json`
/// (`"pending_terminal_sync"`) when a server PATCH fails transiently (e.g. 502) so the next
/// [`Daemon::reconcile_stale_local_runs`] pass finishes the server transition once the server
/// recovers instead of leaving the server run leased until orphan sweep (`agent-board-822`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct PendingTerminalSync {
    pub(super) server_state: RunState,
    pub(super) local_state: LocalRunState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) outcome: Option<serde_json::Value>,
}

/// Wraps an [`UpgradeDeployer`] and records whether `run_upgrade` was actually invoked.
pub(super) struct TrackingDeployer {
    pub(super) inner: Arc<dyn UpgradeDeployer>,
    pub(super) invoked: AtomicBool,
}

impl TrackingDeployer {
    pub(super) fn new(inner: Arc<dyn UpgradeDeployer>) -> Self {
        Self {
            inner,
            invoked: AtomicBool::new(false),
        }
    }

    pub(super) fn was_invoked(&self) -> bool {
        self.invoked.load(Ordering::Acquire)
    }
}

impl UpgradeDeployer for TrackingDeployer {
    fn run_upgrade<'a>(
        &'a self,
        project: &'a Path,
        sha: &'a str,
    ) -> BoxFuture<'a, Result<UpgradeRunOutput>> {
        self.invoked.store(true, Ordering::Release);
        self.inner.run_upgrade(project, sha)
    }
}

/// Returns true when a run's `outcome` JSON already carries non-zero token usage counters.
pub(super) fn outcome_has_tokens(outcome: Option<&serde_json::Value>) -> bool {
    let Some(obj) = outcome.and_then(serde_json::Value::as_object) else {
        return false;
    };
    obj.get("tokens_in")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
        > 0
        || obj
            .get("tokens_out")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0)
            > 0
}

#[derive(Debug, Default, Clone, Copy)]
pub(super) struct ClaimedExecution {
    pub(super) deferred_merge: bool,
    pub(super) deferred_review: bool,
    pub(super) deferred_housekeeping: bool,
    pub(super) tcc_backed_off: bool,
    pub(super) missing_project_held: bool,
    pub(super) runner_auth_backed_off: bool,
    pub(super) stop_pull_tick: bool,
}

/// Out-of-band progress captured across [`Daemon::spawn_claimed_llm_run`] so a
/// `reconcile_budget` timeout that drops the future after worktree creation or
/// [`Runner::spawn`] can still cancel/close the live runner session, terminate any detached
/// process group, and clean up the worktree before cancelling the server run.
#[derive(Default)]
pub(super) struct SpawnProgress {
    pub(super) worktree_id: Option<String>,
    pub(super) runner: Option<Arc<dyn Runner>>,
    pub(super) handle: Option<RunHandle>,
}

#[derive(Debug)]
pub(super) enum ReviewPrep {
    Ready(
        Option<crate::t3::NewWorktree>,
        Option<String>,
        Option<Box<crate::gh::PullRequest>>,
    ),
    WaitForPr(Timestamp),
    WaitForCi {
        url: String,
        pr: Box<crate::gh::PullRequest>,
        wait_until: Timestamp,
    },
    BranchUpdated {
        url: String,
        pr: Box<crate::gh::PullRequest>,
    },
    ConflictingPr {
        url: String,
        pr: Box<crate::gh::PullRequest>,
    },
    FailedChecks {
        url: String,
        pr: Box<crate::gh::PullRequest>,
        failed_checks: Vec<String>,
    },
}

/// Reports a completed or deferred deterministic `Merge` poll back to `board-server`:
/// - For poll-coalesceable deferrals (`should_wait_external()`), transitions the run to
///   `waiting_external` with updated poll metadata.
/// - If the server fails the `waiting_external` PATCH or leaves conflict locks intact
///   (older server), falls back immediately to `succeeded` so `repo:<repo>:merge` and
///   deploy locks are never left held.
pub(super) async fn finish_claimed_merge_run(
    client: &Client,
    run_id: &RunId,
    outcome: &MergeOutcome,
    prev_outcome: Option<&serde_json::Value>,
    had_conflict_keys: bool,
    now: Timestamp,
) -> Option<PendingTerminalSync> {
    let outcome_json = outcome.to_outcome_json_with_poll(prev_outcome, now);
    if outcome.should_wait_external() {
        let wait_update = UpdateRun {
            state: Some(RunState::WaitingExternal),
            outcome: Some(Some(outcome_json.clone())),
            reason: outcome.deferred_reason().map(clip_run_reason),
            ..UpdateRun::default()
        };
        let needs_fallback = match client.update_run(run_id, &wait_update).await {
            Ok(updated) => had_conflict_keys && !updated.conflict_locks.is_empty(),
            Err(err) => {
                tracing::warn!(
                    "parking merge run {run_id} in waiting_external failed ({err:#}); falling back to succeeded"
                );
                true
            }
        };
        if needs_fallback {
            let fallback = UpdateRun {
                state: Some(RunState::Succeeded),
                outcome: Some(Some(outcome_json.clone())),
                ..UpdateRun::default()
            };
            if let Err(err) = client.update_run(run_id, &fallback).await
                && !is_terminal_patch_settled(&err)
            {
                tracing::warn!(
                    "closing fallback deferred merge run {run_id}: {err:#}; keeping local_runs row active for retry"
                );
                return Some(PendingTerminalSync {
                    server_state: RunState::Succeeded,
                    local_state: LocalRunState::Finished,
                    reason: None,
                    outcome: Some(outcome_json),
                });
            }
        }
        None
    } else {
        let update = UpdateRun {
            state: Some(RunState::Succeeded),
            outcome: Some(Some(outcome_json.clone())),
            ..UpdateRun::default()
        };
        match client.update_run(run_id, &update).await {
            Ok(_) => None,
            Err(err) if is_terminal_patch_settled(&err) => None,
            Err(err) => {
                tracing::warn!(
                    "marking merge run {run_id} succeeded: {err:#}; keeping local_runs row active for retry"
                );
                Some(PendingTerminalSync {
                    server_state: RunState::Succeeded,
                    local_state: LocalRunState::Finished,
                    reason: None,
                    outcome: Some(outcome_json),
                })
            }
        }
    }
}

pub(super) fn is_terminal_patch_settled(err: &anyhow::Error) -> bool {
    matches!(
        error_code(err),
        Some(ErrorCode::InvalidTransition | ErrorCode::NotFound)
    )
}

pub(super) fn choose_valid_terminal(from: RunState, desired: RunState) -> Option<RunState> {
    let candidates = match desired {
        RunState::Preempted => [
            RunState::Preempted,
            RunState::Orphaned,
            RunState::Failed,
            RunState::Cancelled,
        ],
        _ => [
            desired,
            RunState::Failed,
            RunState::Cancelled,
            RunState::Orphaned,
        ],
    };
    candidates
        .into_iter()
        .find(|&target| from.can_transition_to(target))
}

pub(super) fn parse_pending_terminal_sync(meta_json: Option<&str>) -> Option<PendingTerminalSync> {
    let raw = meta_json?;
    let val = serde_json::from_str::<serde_json::Value>(raw).ok()?;
    let pending = val.get("pending_terminal_sync")?;
    serde_json::from_value(pending.clone()).ok()
}

pub(super) fn merge_outcome_json(
    existing: Option<&serde_json::Value>,
    patch: &serde_json::Value,
) -> serde_json::Value {
    let mut base = existing
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    if let Some(obj) = patch.as_object() {
        for (k, v) in obj {
            base.insert(k.clone(), v.clone());
        }
        serde_json::Value::Object(base)
    } else {
        patch.clone()
    }
}

pub(super) fn local_run_from_claimed(
    claimed: &ClaimedRun,
    state: LocalRunState,
    now: Timestamp,
) -> LocalRunRecord {
    LocalRunRecord {
        run_id: claimed.run.id.as_str().to_owned(),
        task_id: claimed.task_id.clone(),
        board: claimed.board.clone(),
        kind: run_kind_str(claimed.run.kind).to_owned(),
        runner: claimed.run.runner.clone(),
        session_id: None,
        worktree_path: None,
        branch: None,
        cost_units: claimed.run.cost_units,
        pid: None,
        process_identity: None,
        state,
        lease_expires_at: claimed.run.lease_expires_at,
        created_at: now,
        updated_at: now,
        meta_json: serde_json::to_string(claimed).ok(),
    }
}

pub(super) fn local_run_from_managed(run: &ManagedRun, now: Timestamp) -> LocalRunRecord {
    LocalRunRecord {
        run_id: run.run_id.as_str().to_owned(),
        task_id: run.task_id.clone(),
        board: run.board.clone(),
        kind: run_kind_str(run.kind).to_owned(),
        runner: run.runner.clone(),
        session_id: run.native_id.clone(),
        worktree_path: run.worktree_path.clone(),
        branch: run.branch.clone(),
        cost_units: run.cost_units,
        pid: None,
        process_identity: None,
        state: LocalRunState::Running,
        lease_expires_at: run.lease_expires_at,
        created_at: run.started_at,
        updated_at: now,
        meta_json: serde_json::to_string(run).ok(),
    }
}

/// Replaces control characters rejected by `board-server` `check_text` (keeping `\n`,
/// `\r`, and `\t`) with spaces and clips a run reason to the server's
/// `RUN_REASON_CHARS_MAX` (500-char) limit.
pub(super) fn clip_run_reason(reason: &str) -> String {
    const MAX: usize = 500;
    let sanitize = |c: char| {
        if c.is_control() && !matches!(c, '\n' | '\r' | '\t') {
            ' '
        } else {
            c
        }
    };
    let mut chars = reason.chars();
    let mut out = String::with_capacity(reason.len().min(MAX * 4));
    for c in chars.by_ref().take(MAX) {
        out.push(sanitize(c));
    }
    if chars.next().is_some() {
        out.pop();
        out.push('…');
    }
    out
}

pub(super) fn map_runner_event_kind(kind: RunEventKind) -> ProtoRunEventKind {
    match kind {
        RunEventKind::Phase => ProtoRunEventKind::Phase,
        RunEventKind::Tool => ProtoRunEventKind::Tool,
        RunEventKind::Note => ProtoRunEventKind::Note,
        RunEventKind::Message => ProtoRunEventKind::Message,
        RunEventKind::Pr => ProtoRunEventKind::Pr,
        RunEventKind::Error => ProtoRunEventKind::Error,
        RunEventKind::Cancelled => ProtoRunEventKind::Cancelled,
        RunEventKind::Done => ProtoRunEventKind::Done,
        RunEventKind::Unknown => ProtoRunEventKind::Note,
    }
}

impl Daemon {
    // -------------------------------------------------------------------------
    // Capability-matched pull dispatch (`POST /v1/dispatch/claim`, Slice 2.2)
    // -------------------------------------------------------------------------

    /// Available weighted resource units for `POST /v1/dispatch/claim` combining `daemon.db`
    /// headroom, live OS memory gate state, and in-flight startup memory reservation.
    #[cfg(test)]
    pub(super) fn free_units_for_claim(&self) -> u32 {
        self.effective_free_units_and_memory((self.clock)()).0
    }

    /// Ensures this device's `dispatch:<device>` agent is registered with the server.
    pub(super) async fn ensure_dispatch_registered(&mut self) -> Result<AgentId> {
        let agent = self.dispatch_agent();
        if !self.dispatch_registered {
            self.register_dispatch(&agent).await?;
            self.dispatch_registered = true;
        }
        Ok(agent)
    }

    /// Runs one capability-matched pull-dispatch reconcile pass. Returns `Ok(true)` when
    /// handled in pull mode, or `Ok(false)` in `DispatchMode::Auto` when the server returns
    /// 404/405 for `POST /v1/dispatch/claim` so the caller immediately falls back to legacy
    /// board-lease dispatch.
    pub(super) async fn reconcile_pull(
        &mut self,
        boards: &[Board],
        now: Timestamp,
        reconcile_deadline: tokio::time::Instant,
    ) -> Result<bool> {
        let pull_confirmed = self.dispatch_claim_supported == Some(true)
            || self.ctx.config.dispatch_mode == DispatchMode::Pull;
        if let Err(err) = self.renew_runs(now).await {
            tracing::warn!("renewing managed runs: {err:#}");
        }
        self.reconcile_stale_local_runs(now).await;
        if self.self_restart_draining(now) {
            if let Err(err) = self.poll_sticky_wakes(now).await {
                tracing::warn!("polling device sticky wakes while draining: {err:#}");
            }
            if let Err(err) = self.flush_run_events(now).await {
                tracing::warn!("flushing live run events while draining: {err:#}");
            }
            return Ok(true);
        }
        if pull_confirmed && (!self.state.workers.is_empty() || !self.state.judges.is_empty()) {
            self.retire_legacy_runs(now).await;
        }
        let track_interactive_load = pull_confirmed
            || device::run_limit(&self.ctx.config, self.default_run_limit) < usize::MAX
            || self.ctx.config.weight_units.is_some();
        if track_interactive_load
            && let Some(host) = self
                .interactive_host
                .as_ref()
                .filter(|h| h.kind() != "none")
                .cloned()
        {
            let running = self.query_interactive_running(host.as_ref()).await;
            if pull_confirmed && let Some(unknown) = running.unknown() {
                tracing::warn!(
                    "{unknown}; holding LLM pull claims in this pass to protect device memory"
                );
                let hold_board = boards
                    .first()
                    .map(|b| b.slug.clone())
                    .unwrap_or_else(|| self.ctx.config.feedback_board());
                self.record_hold(
                    "pull",
                    &hold_board,
                    "pull_dispatch",
                    self.run_limit(),
                    &unknown,
                    now,
                );
            }
            self.running = Some(running);
            self.sync_t3_hold_warning(now);
        }
        let t3_load_unknown = self.load_unknown().is_some();
        self.sync_resource_ledger(now);
        let memory_transitioned = self.refresh_memory_gate(now).await;

        let mut deferred_merge = self.merge_backoffs.has_active_wait(now);
        let mut merge_deferred_this_tick: BTreeMap<TaskId, Option<(Timestamp, i64)>> =
            BTreeMap::new();
        self.review_deferred_this_tick.clear();
        let mut deferred_review = self.review_waits.has_active_wait(now);
        let mut deferred_housekeeping = false;
        let mut claimed_any = false;
        let mut heartbeat_dirty = self.t3_holds_heartbeat_dirty() || memory_transitioned;

        for _ in 0..PULL_CLAIMS_PER_TICK_MAX {
            if self.self_restart_draining(now) {
                break;
            }
            let remaining_budget =
                reconcile_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining_budget < PULL_CLAIM_BUDGET_MARGIN {
                tracing::info!(
                    "reconcile_pull: stopping further dispatch/claim calls with {}ms remaining in {}s reconcile_budget (margin {}s); remaining work waits for next tick",
                    remaining_budget.as_millis(),
                    self.timing.reconcile_budget.as_secs(),
                    PULL_CLAIM_BUDGET_MARGIN.as_secs(),
                );
                break;
            }
            let (free_units, _, memory_snapshot) = self.effective_free_units_and_memory(now);
            let memory_gate_tripped = self.memory_gate_tripped();
            let needs_probe = self.dispatch_claim_supported.is_none()
                && self.ctx.config.dispatch_mode == DispatchMode::Auto;
            if free_units == 0 && !memory_gate_tripped && !needs_probe {
                break;
            }
            let configured_repos = device::configured_repos(&self.ctx.config);
            let available_repos = self.available_repos(now);
            let available_runners = self.available_claim_runners(now);
            let has_llm_runner = available_runners
                .iter()
                .any(|r| r != DETERMINISTIC_RUNNER_KIND);
            // When every configured `[projects]` repo on this device is in macOS TCC backoff
            // and no healthy `[board_projects]` checkout remains, withhold repo-dependent kinds
            // so an empty `req.repos` cannot fall back to a stale `device.repos` on the server
            // and re-claim failing work.
            let all_repos_backed_off = !configured_repos.is_empty()
                && available_repos.is_empty()
                && !self.has_healthy_board_project(now);

            let acp_auth_backoff = self.active_acp_auth_backoff(now);
            let mut supported_kinds = Vec::new();
            if has_llm_runner
                && !t3_load_unknown
                && !all_repos_backed_off
                && !memory_gate_tripped
                && free_units > 0
            {
                let mut withheld_judges: Vec<&'static str> = Vec::new();
                for kind in [
                    RunKind::Worker,
                    RunKind::Review,
                    RunKind::Verdict,
                    RunKind::Triage,
                    RunKind::Goal,
                    RunKind::Curate,
                ] {
                    // While `acp` is configured on this device and temporarily in device-wide
                    // auth backoff, withhold headless single-shot judge kinds so they do not
                    // fall back onto visible `t3` threads on the same host (letting healthy
                    // peer devices with `acp` claim them, and resuming here once backoff
                    // expires or clears; `agent-board-987`).
                    if acp_auth_backoff.is_some() && is_single_shot_judge_kind(kind) {
                        withheld_judges.push(run_kind_str(kind));
                        continue;
                    }
                    if kind == RunKind::Review && deferred_review {
                        continue;
                    }
                    if self.llm_spawn_backoffs.is_kind_held(kind, now) {
                        continue;
                    }
                    supported_kinds.push(kind);
                }
                if let Some(ref backoff) = acp_auth_backoff
                    && !withheld_judges.is_empty()
                    && !backoff.judge_withhold_recorded
                {
                    let remaining_secs = (backoff.until - now).num_seconds().max(0);
                    let cause = format!(
                        "withholding single-shot judge kinds ({}) from dispatch/claim on {} while \
                         runner acp is in auth backoff for {}s until {} (attempt {}); remaining \
                         runners [{}] keep non-judge work while healthy acp peers claim judges: {}",
                        withheld_judges.join(", "),
                        self.ctx.device,
                        remaining_secs,
                        backoff.until.to_rfc3339(),
                        backoff.attempts,
                        available_runners.join(", "),
                        backoff.error,
                    );
                    // Record before acting (Trail Rule).
                    let trail_path = self.record_drop(
                        "acp_auth_backoff_judges_withheld",
                        None,
                        None,
                        None,
                        &cause,
                        serde_json::json!({
                            "runner": "acp",
                            "withheld_kinds": withheld_judges,
                            "available_runners": available_runners,
                            "backoff_secs": backoff.delay.num_seconds(),
                            "remaining_secs": remaining_secs,
                            "backoff_until": backoff.until,
                            "attempts": backoff.attempts,
                            "error": backoff.error,
                        }),
                        now,
                    );
                    self.runner_auth_backoffs
                        .mark_judge_withhold_recorded("acp");
                    tracing::info!(
                        "{cause} (trail: {})",
                        trail_path
                            .as_deref()
                            .map(|p| p.display().to_string())
                            .unwrap_or_else(|| "write failed".to_owned()),
                    );
                }
                supported_kinds.push(RunKind::Command);
            }
            if !deferred_merge && !all_repos_backed_off && !self.is_gh_auth_backed_off(now) {
                supported_kinds.push(RunKind::Merge);
            }
            if !deferred_housekeeping {
                supported_kinds.push(RunKind::Housekeeping);
            }
            if supported_kinds.is_empty() {
                if !needs_probe {
                    break;
                }
                supported_kinds.push(RunKind::Housekeeping);
            }

            let repos_before = available_repos.clone();
            let req = DispatchClaimRequest {
                device: self.ctx.device.clone(),
                free_units: if memory_gate_tripped {
                    0
                } else if t3_load_unknown && !needs_probe {
                    free_units.min(1)
                } else {
                    free_units
                },
                memory: memory_snapshot,
                runners: available_runners,
                capabilities: self.advertised_capabilities(),
                repos: available_repos,
                supported_kinds,
                quota_bucket: Some(self.ctx.config.quota_bucket()),
                max_claims: Some(1),
            };
            let resp = match self.client().dispatch_claim(&req).await {
                Ok(resp) => {
                    self.dispatch_claim_supported = Some(true);
                    let claim_draining = resp
                        .holds_summary
                        .iter()
                        .any(|h| h.reason == board_proto::DispatchHoldReason::Drain);
                    self.set_server_device_draining(claim_draining);
                    resp
                }
                Err(err)
                    if is_heartbeat_unsupported(&err)
                        && self.ctx.config.dispatch_mode == DispatchMode::Auto =>
                {
                    self.dispatch_claim_supported = Some(false);
                    tracing::info!(
                        "server does not support POST /v1/dispatch/claim ({err:#}); falling back to legacy board-lease dispatch"
                    );
                    return Ok(false);
                }
                Err(err) => {
                    return Err(err.context("claiming work via POST /v1/dispatch/claim"));
                }
            };
            if resp.claimed.is_empty() {
                if !resp.holds_summary.is_empty() && !claimed_any {
                    tracing::debug!(
                        "dispatch/claim returned 0 runs (free_units={free_units}): {:?}",
                        resp.holds_summary
                    );
                }
                break;
            }
            claimed_any = true;
            let mut stop_pull_tick = false;
            let mut newly_tcc_backed_off = false;
            let mut newly_missing_project_held = false;
            let mut newly_runner_auth_backed_off = false;
            for claimed in resp.claimed {
                let exec = self
                    .execute_claimed_run_with_deadline(
                        claimed,
                        now,
                        Some(reconcile_deadline),
                        &mut merge_deferred_this_tick,
                    )
                    .await;
                deferred_merge |= exec.deferred_merge;
                deferred_review |= exec.deferred_review;
                deferred_housekeeping |= exec.deferred_housekeeping;
                newly_tcc_backed_off |= exec.tcc_backed_off;
                newly_missing_project_held |= exec.missing_project_held;
                newly_runner_auth_backed_off |= exec.runner_auth_backed_off;
                heartbeat_dirty |=
                    exec.tcc_backed_off || exec.missing_project_held || exec.runner_auth_backed_off;
                stop_pull_tick |= exec.stop_pull_tick;
            }
            self.sync_resource_ledger(now);
            // Refresh the device heartbeat immediately when a newly triggered runner auth backoff
            // removes a runner from `device.runners`, when a newly triggered TCC backoff drops
            // `available_repos` to empty while a healthy `[board_projects]` remains, or when a
            // newly triggered missing-project hold removes a repo from `available_repos` so stale
            // `device.repos` on the server cannot re-match held work.
            let repos_after = self.available_repos(now);
            if (newly_runner_auth_backed_off
                || (newly_tcc_backed_off && repos_after.is_empty())
                || (newly_missing_project_held && repos_after != repos_before))
                && !self.heartbeat_unsupported
            {
                let body = self.build_heartbeat_at(now);
                match self
                    .client()
                    .device_heartbeat(&self.ctx.device, &body)
                    .await
                {
                    Ok(entry) => {
                        self.set_server_device_draining(entry.drain);
                        heartbeat_dirty = false;
                        if let Some(holds) = body.t3_list_holds {
                            self.last_reported_t3_holds = Some(holds);
                        }
                    }
                    Err(err) if is_heartbeat_unsupported(&err) => {
                        self.heartbeat_unsupported = true;
                        heartbeat_dirty = false;
                    }
                    Err(err) => {
                        tracing::warn!("refreshing device heartbeat after device backoff: {err:#}");
                    }
                }
            }
            if stop_pull_tick {
                break;
            }
        }
        if heartbeat_dirty && !self.heartbeat_unsupported {
            let body = self.build_heartbeat_at(now);
            match self
                .client()
                .device_heartbeat(&self.ctx.device, &body)
                .await
            {
                Ok(entry) => {
                    self.set_server_device_draining(entry.drain);
                    if let Some(holds) = body.t3_list_holds {
                        self.last_reported_t3_holds = Some(holds);
                    }
                }
                Err(err) => {
                    if is_heartbeat_unsupported(&err) {
                        self.heartbeat_unsupported = true;
                    } else {
                        tracing::warn!("refreshing device heartbeat after device backoff: {err:#}");
                    }
                }
            }
        }

        // Once pull mode is confirmed active, retire any carried-over legacy runs and release
        // any stale legacy 45m board coordinator leases held by this device so no board remains
        // pinned to one machine.
        if self.dispatch_claim_supported == Some(true) {
            if !pull_confirmed && (!self.state.workers.is_empty() || !self.state.judges.is_empty())
            {
                self.retire_legacy_runs(now).await;
            }
            if !pull_confirmed && let Some(unknown) = self.load_unknown() {
                let hold_board = boards
                    .first()
                    .map(|b| b.slug.clone())
                    .unwrap_or_else(|| self.ctx.config.feedback_board());
                self.record_hold(
                    "pull",
                    &hold_board,
                    "pull_dispatch",
                    self.run_limit(),
                    &unknown,
                    now,
                );
            }
            let dispatch_agent = self.dispatch_agent();
            for board in boards {
                if board.coordinator.as_ref() == Some(&dispatch_agent) {
                    self.release(&board.slug).await;
                }
            }
            self.state.owed.retain(|step| now - step.at() < WAKE_TTL);
            self.state
                .idle_notices
                .retain(|_, n| now - n.noticed < USAGE_STOP_KEPT);
        }

        if let Err(err) = self.poll_sticky_wakes(now).await {
            tracing::warn!("polling device sticky wakes: {err:#}");
        }
        if let Err(err) = self.flush_run_events(now).await {
            tracing::warn!("flushing live run events: {err:#}");
        }
        if !self.orphaned_transcripts_checked {
            let (_, complete) = self.reconcile_orphaned_transcripts_checked(now).await;
            self.orphaned_transcripts_checked = complete;
        }
        if self
            .last_token_backfill
            .is_none_or(|at| now - at >= TimeDelta::minutes(5))
        {
            let (_backfilled, complete) = self.backfill_missing_run_tokens_inner(now).await;
            if complete {
                self.last_token_backfill = Some(now);
            }
        }
        self.notify_archive_worker();
        self.cleanup_ended_worktrees(now).await;
        self.reconcile_local_interactive_agents_budgeted(now, reconcile_deadline, true)
            .await;
        self.reconcile_local_antigravity_agents(now).await;
        if let Err(err) = self.poll_pr_watches(now).await {
            tracing::warn!("polling PR watches: {err:#}");
        }
        self.state
            .merges
            .retain(|task, _| self.boards.contains_key(&task.board()));
        self.reconcile_pull_missing_project_holds(boards, now);
        self.sync_resource_ledger(now);
        self.save_at(now)?;
        Ok(true)
    }

    /// Retires finished legacy `state.workers` and `state.judges` carried across an upgrade
    /// from legacy board-lease dispatch into pull mode so their `cost_units` and worktrees do
    /// not stay leaked in `daemon.db`.
    pub(super) async fn retire_legacy_runs(&mut self, now: Timestamp) {
        let worker_tasks: Vec<TaskId> = self.state.workers.keys().cloned().collect();
        for task_id in worker_tasks {
            let Some(worker) = self.state.workers.get(&task_id).cloned() else {
                continue;
            };
            let Some(thread) = worker.thread.as_deref() else {
                if now - worker.started_at >= RUN_START_GRACE {
                    self.state.workers.remove(&task_id);
                    if let Some(wt_id) = worker.worktree_id.as_deref() {
                        self.cleanup_worktree(wt_id, now).await;
                    }
                }
                continue;
            };
            let runner_kind = worker.runner.as_deref().unwrap_or(self.runner.kind());
            let runner = match self.runners.resolve(Some(runner_kind)) {
                Ok(r) => r,
                Err(_) => Arc::clone(&self.runner),
            };
            let mut handle = RunHandle::new(runner.kind(), thread);
            if let Some(wd) = &worker.worktree_path {
                handle = handle.with_workdir(wd);
            }
            let ended = match tokio::time::timeout(self.timing.thread_check, runner.status(&handle))
                .await
            {
                Ok(Ok(status)) => {
                    !status.runnable || (!status.busy && status.runs.unwrap_or(0) > 0)
                }
                _ => false,
            };
            if ended {
                if let Some(run_id) = worker.run_id.as_deref() {
                    let _ =
                        self.db
                            .update_local_run_state(run_id, LocalRunState::Finished, None, now);
                } else {
                    let _ = self.db.finish_local_runs_for_task(
                        "worker",
                        &task_id,
                        LocalRunState::Finished,
                        now,
                    );
                }
                self.state.workers.remove(&task_id);
                if let Some(wt_id) = worker.worktree_id.as_deref() {
                    let source_run_id = worker.run_id.as_deref().unwrap_or(wt_id);
                    self.stash_build_cache_before_cleanup(
                        wt_id,
                        std::slice::from_ref(&task_id),
                        "worker",
                        source_run_id,
                        now,
                    )
                    .await;
                    self.cleanup_worktree(wt_id, now).await;
                }
            }
        }
        let judges = self.state.judges.clone();
        let mut keep = Vec::with_capacity(judges.len());
        for judge in judges {
            let Some(thread) = judge.thread.as_deref() else {
                if now - judge.started_at < RUN_START_GRACE {
                    keep.push(judge);
                } else if let Some(wt_id) = judge.worktree_id.as_deref() {
                    self.cleanup_worktree(wt_id, now).await;
                }
                continue;
            };
            let runner_kind = judge.runner.as_deref().unwrap_or(self.runner.kind());
            let runner = match self.runners.resolve(Some(runner_kind)) {
                Ok(r) => r,
                Err(_) => Arc::clone(&self.runner),
            };
            let mut handle = RunHandle::new(runner.kind(), thread);
            if let Some(wd) = &judge.worktree_path {
                handle = handle.with_workdir(wd);
            }
            let ended = match tokio::time::timeout(self.timing.thread_check, runner.status(&handle))
                .await
            {
                Ok(Ok(status)) => {
                    !status.runnable || (!status.busy && status.runs.unwrap_or(0) > 0)
                }
                _ => false,
            };
            if ended {
                if let Some(run_id) = judge.run_id.as_deref() {
                    let _ =
                        self.db
                            .update_local_run_state(run_id, LocalRunState::Finished, None, now);
                } else {
                    let _ =
                        self.db
                            .finish_local_run_by_session(thread, LocalRunState::Finished, now);
                }
                if let Some(wt_id) = judge.worktree_id.as_deref() {
                    if judge.kind == JudgeKind::Review {
                        let source_run_id = judge.run_id.as_deref().unwrap_or(wt_id);
                        self.stash_build_cache_before_cleanup(
                            wt_id,
                            &judge.tasks,
                            "review",
                            source_run_id,
                            now,
                        )
                        .await;
                    }
                    self.cleanup_worktree(wt_id, now).await;
                }
            } else {
                keep.push(judge);
            }
        }
        self.state.judges = keep;
    }

    /// Executes one `ClaimedRun` returned by `POST /v1/dispatch/claim` with write-before-act
    /// intent persistence in `daemon.db` (`local_runs` + `resource_ledger`).
    #[cfg(test)]
    pub(super) async fn execute_claimed_run(
        &mut self,
        claimed: ClaimedRun,
        now: Timestamp,
        merge_deferred_this_tick: &mut BTreeMap<TaskId, Option<(Timestamp, i64)>>,
    ) -> ClaimedExecution {
        self.execute_claimed_run_with_deadline(claimed, now, None, merge_deferred_this_tick)
            .await
    }

    /// Executes one `ClaimedRun`, optionally bounding LLM spawn preparation inside
    /// `reconcile_deadline - SPAWN_CLEANUP_MARGIN` so a slow `git fetch` / `gh` / `acp`
    /// startup cancels cleanly (releasing server conflict locks and avoiding an untracked
    /// `Intent` row) before `reconcile_logged`'s outer timeout drops the future.
    pub(super) async fn execute_claimed_run_with_deadline(
        &mut self,
        claimed: ClaimedRun,
        now: Timestamp,
        reconcile_deadline: Option<tokio::time::Instant>,
        merge_deferred_this_tick: &mut BTreeMap<TaskId, Option<(Timestamp, i64)>>,
    ) -> ClaimedExecution {
        let run_id = claimed.run.id.clone();
        let run_id_str = run_id.as_str().to_owned();
        let resource_entry_id = format!("run:{run_id}");
        let mut local_run = LocalRunRecord {
            run_id: run_id_str.clone(),
            task_id: claimed.task_id.clone(),
            board: claimed.board.clone(),
            kind: run_kind_str(claimed.run.kind).to_owned(),
            runner: claimed.run.runner.clone(),
            session_id: None,
            worktree_path: None,
            branch: None,
            cost_units: claimed.run.cost_units,
            pid: None,
            process_identity: None,
            state: LocalRunState::Intent,
            lease_expires_at: claimed.run.lease_expires_at,
            created_at: now,
            updated_at: now,
            meta_json: serde_json::to_string(&claimed).ok(),
        };
        if let Err(err) = self.db.upsert_local_run(&local_run) {
            tracing::warn!("persisting intent for claimed run {run_id}: {err:#}");
            self.fail_claimed_run(
                &claimed,
                &format!("failed to persist local run intent: {err:#}"),
                now,
            )
            .await;
            return ClaimedExecution {
                stop_pull_tick: true,
                ..ClaimedExecution::default()
            };
        }
        let ledger_entry = ResourceEntry {
            entry_id: resource_entry_id.clone(),
            origin: ResourceOrigin::Managed,
            agent_id: None,
            run_id: Some(run_id_str.clone()),
            cost_units: claimed.run.cost_units,
            updated_at: now,
        };
        if let Err(err) = self.db.upsert_resource(&ledger_entry) {
            tracing::warn!("recording resource_ledger intent for run {run_id}: {err:#}");
        }

        match claimed.run.kind {
            RunKind::Merge => {
                self.execute_claimed_merge(&claimed, &mut local_run, now, merge_deferred_this_tick)
                    .await
            }
            RunKind::Housekeeping => {
                self.execute_claimed_housekeeping(&claimed, &mut local_run, now)
                    .await
            }
            RunKind::Worker
            | RunKind::Review
            | RunKind::Verdict
            | RunKind::Triage
            | RunKind::Goal
            | RunKind::Curate
            | RunKind::Command => {
                let mut observed_task_stamp: Option<(Timestamp, i64)> = None;
                let mut spawn_progress = SpawnProgress::default();
                let spawn_outcome = if let Some(deadline) = reconcile_deadline {
                    let spawn_budget = deadline
                        .saturating_duration_since(tokio::time::Instant::now())
                        .saturating_sub(SPAWN_CLEANUP_MARGIN);
                    tokio::time::timeout(
                        spawn_budget,
                        self.spawn_claimed_llm_run(
                            &claimed,
                            &mut local_run,
                            &mut observed_task_stamp,
                            &mut spawn_progress,
                            now,
                        ),
                    )
                    .await
                } else {
                    Ok(self
                        .spawn_claimed_llm_run(
                            &claimed,
                            &mut local_run,
                            &mut observed_task_stamp,
                            &mut spawn_progress,
                            now,
                        )
                        .await)
                };
                match spawn_outcome {
                    Ok(Ok(exec)) => exec,
                    Ok(Err(err)) => {
                        tracing::warn!(
                            "spawning claimed {} run {run_id} on {}: {err:#}",
                            run_kind_str(claimed.run.kind),
                            claimed.board
                        );
                        if claimed.run.kind != RunKind::Command {
                            self.llm_spawn_backoffs.record_failure(
                                &claimed,
                                observed_task_stamp,
                                now,
                            );
                        }
                        self.fail_claimed_run(&claimed, &format!("{err:#}"), now)
                            .await;
                        ClaimedExecution {
                            stop_pull_tick: true,
                            ..ClaimedExecution::default()
                        }
                    }
                    Err(_) => {
                        // If spawn already succeeded and registered the live run in `managed_runs`
                        // before hitting the deadline during post-spawn start-note delivery, keep
                        // the live run intact and stop claiming further work this tick.
                        if self.state.managed_runs.contains_key(&run_id) {
                            tracing::warn!(
                                "post-spawn housekeeping for {} run {run_id} on {} exceeded reconcile_budget margin; keeping live run and ending pull tick",
                                run_kind_str(claimed.run.kind),
                                claimed.board
                            );
                            return ClaimedExecution {
                                stop_pull_tick: true,
                                ..ClaimedExecution::default()
                            };
                        }
                        self.cleanup_timed_out_llm_spawn(
                            &claimed,
                            &local_run,
                            observed_task_stamp,
                            &mut spawn_progress,
                            reconcile_deadline,
                            now,
                        )
                        .await
                    }
                }
            }
            RunKind::Interactive | RunKind::Unknown => {
                self.fail_claimed_run(
                    &claimed,
                    "unsupported run kind returned by dispatch/claim",
                    now,
                )
                .await;
                ClaimedExecution::default()
            }
        }
    }

    pub(super) async fn execute_claimed_merge(
        &mut self,
        claimed: &ClaimedRun,
        local_run: &mut LocalRunRecord,
        now: Timestamp,
        merge_deferred_this_tick: &mut BTreeMap<TaskId, Option<(Timestamp, i64)>>,
    ) -> ClaimedExecution {
        let run_id = &claimed.run.id;
        let Some(task_id) = claimed.task_id.as_ref() else {
            self.fail_claimed_run(claimed, "merge run has no task_id", now)
                .await;
            return ClaimedExecution {
                deferred_merge: true,
                ..ClaimedExecution::default()
            };
        };
        // Older servers without server-side per-task merge cooldown re-offer the exact same
        // task immediately inside the same reconcile tick with no intervening note/update.
        // If the task DID change mid-tick (new note or update), a new server legitimately
        // cleared cooldown and we execute it rather than cancelling or engaging backoff.
        if let Some(prev_stamp) = merge_deferred_this_tick.get(task_id).copied() {
            let current_stamp = self.client().task(task_id).await.ok().map(|d| {
                (
                    d.task.updated_at,
                    d.notes.iter().map(|n| n.id).max().unwrap_or(0),
                )
            });
            let unchanged = match (prev_stamp, current_stamp) {
                (Some(prev), Some(curr)) => prev == curr,
                _ => true,
            };
            if unchanged {
                let reason =
                    "skipped duplicate merge claim within same tick (older server)".to_owned();
                let update = UpdateRun {
                    state: Some(RunState::Cancelled),
                    reason: Some(reason.clone()),
                    ..UpdateRun::default()
                };
                match self.client().update_run(run_id, &update).await {
                    Ok(_) => {
                        let _ = self.db.update_local_run_state(
                            run_id.as_str(),
                            LocalRunState::Cancelled,
                            None,
                            now,
                        );
                    }
                    Err(err) if is_terminal_patch_settled(&err) => {
                        let _ = self.db.update_local_run_state(
                            run_id.as_str(),
                            LocalRunState::Cancelled,
                            None,
                            now,
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            "cancelling duplicate merge run {run_id}: {err:#}; keeping local_runs row active for retry"
                        );
                        self.defer_local_run_terminal_sync(
                            run_id,
                            &PendingTerminalSync {
                                server_state: RunState::Cancelled,
                                local_state: LocalRunState::Cancelled,
                                reason: Some(reason),
                                outcome: None,
                            },
                            true,
                            Some(local_run_from_claimed(claimed, LocalRunState::Intent, now)),
                            now,
                        );
                    }
                }
                let _ = self.db.remove_resource(&format!("run:{run_id}"));
                self.merge_backoffs
                    .record(task_id.clone(), now + PR_READ_EVERY, now);
                return ClaimedExecution {
                    deferred_merge: true,
                    ..ClaimedExecution::default()
                };
            }
        }
        let agent = match self.ensure_dispatch_registered().await {
            Ok(agent) => agent,
            Err(err) => {
                self.fail_claimed_run(
                    claimed,
                    &format!("registering dispatch agent: {err:#}"),
                    now,
                )
                .await;
                return ClaimedExecution {
                    deferred_merge: true,
                    ..ClaimedExecution::default()
                };
            }
        };
        if let Err(err) = self
            .client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(RunState::Running),
                    agent_id: Some(Some(agent.clone())),
                    lease_ttl_secs: Some(RUN_LEASE_TTL_SECS_DEFAULT),
                    ..UpdateRun::default()
                },
            )
            .await
        {
            self.fail_claimed_run(
                claimed,
                &format!("transitioning merge run to running: {err:#}"),
                now,
            )
            .await;
            return ClaimedExecution {
                deferred_merge: true,
                ..ClaimedExecution::default()
            };
        }
        local_run.runner = DETERMINISTIC_RUNNER_KIND.to_owned();
        local_run.state = LocalRunState::Running;
        local_run.updated_at = now;
        let _ = self.db.upsert_local_run(local_run);

        let board = match self.boards.get(&claimed.board).cloned() {
            Some(board) => board,
            None => match self.client().board(&claimed.board).await {
                Ok(board) => {
                    self.boards.insert(board.slug.clone(), board.clone());
                    board
                }
                Err(err) => {
                    self.fail_claimed_run(claimed, &format!("reading board: {err:#}"), now)
                        .await;
                    return ClaimedExecution {
                        deferred_merge: true,
                        ..ClaimedExecution::default()
                    };
                }
            },
        };
        let config_snapshot = self.ctx.config.clone();
        let home_root = self.ctx.home.root().to_path_buf();
        let agent_client = self.client().with_agent(Some(agent.clone()));

        // Long-running deterministic `after-merge-deploy` runs invoke
        // `deploy/upgrade.sh --yes --no-restart-local <sha>` which can take several minutes
        // (> `reconcile_budget` 90s). Spawn them off the reconcile loop with periodic server
        // lease renewal so they are never SIGKILLed mid-upgrade, finish `task_done` +
        // `PATCH /v1/runs/{id} state=succeeded` cleanly, and only THEN trigger a detached
        // graceful self-restart when the installed binary commit actually changed.
        if claimed
            .run
            .title
            .as_deref()
            .is_some_and(|t| t.starts_with("after-merge-deploy "))
        {
            let run_id_owned = run_id.clone();
            let train_tasks = if claimed.tasks.is_empty() {
                vec![task_id.clone()]
            } else {
                claimed.tasks.clone()
            };
            let agent_owned = agent.clone();
            let run_client = self.client().clone();
            let gh = Arc::clone(&self.gh);
            let deployer = TrackingDeployer::new(Arc::clone(&self.upgrade_deployer));
            let board_owned = board.clone();
            let claimed_repo = claimed.repo.clone();
            let prev_outcome = claimed.run.outcome.clone();
            let had_conflict_keys = !claimed.conflict_keys.is_empty();
            let handle = tokio::spawn(async move {
                let runner = DeterministicRunner::new();
                let mut local_merges = BTreeMap::new();
                let mut renew_interval = tokio::time::interval(Duration::from_secs(60));
                renew_interval.tick().await;
                let deploy_fut = runner.execute_deploy_train_with_detail_deployer(
                    &board_owned,
                    &train_tasks,
                    &agent_owned,
                    &agent_client,
                    &*gh,
                    &deployer,
                    |detail| {
                        let lease_repos = board_proto::lease_repos_from_history(&detail.history);
                        project_for_target_repo_config(
                            &config_snapshot,
                            &board_owned,
                            claimed_repo.as_deref(),
                            Some(&detail.task),
                            &lease_repos,
                        )
                        .map(|(_, p)| p)
                        .unwrap_or_else(|| home_root.clone())
                    },
                    &mut local_merges,
                    now,
                );
                tokio::pin!(deploy_fut);
                let result = loop {
                    tokio::select! {
                        res = &mut deploy_fut => break res,
                        _ = renew_interval.tick() => {
                            let renew = UpdateRun {
                                lease_ttl_secs: Some(board_proto::RUN_LEASE_TTL_SECS_DEFAULT),
                                ..UpdateRun::default()
                            };
                            if let Err(err) = run_client.update_run(&run_id_owned, &renew).await {
                                tracing::warn!(
                                    "renewing lease for background after-merge-deploy run {run_id_owned}: {err:#}"
                                );
                            }
                        }
                    }
                };
                let check_self_restart = deployer.was_invoked();
                match result {
                    Ok(outcome) => {
                        let pending_sync = finish_claimed_merge_run(
                            &run_client,
                            &run_id_owned,
                            &outcome,
                            prev_outcome.as_ref(),
                            had_conflict_keys,
                            now,
                        )
                        .await;
                        BgMergeResult {
                            local_state: LocalRunState::Finished,
                            check_self_restart,
                            pending_sync,
                            gh_auth_error: None,
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            "background after-merge-deploy run {run_id_owned} failed: {err:#}"
                        );
                        let detail = format!("{err:#}");
                        let gh_auth_error = (err
                            .chain()
                            .all(|c| c.downcast_ref::<ServerError>().is_none())
                            && is_gh_auth_error(&detail))
                        .then_some(detail.clone());
                        let reason = clip_run_reason(&detail);
                        let update = UpdateRun {
                            state: Some(RunState::Failed),
                            reason: Some(reason.clone()),
                            ..UpdateRun::default()
                        };
                        let pending_sync = match run_client.update_run(&run_id_owned, &update).await
                        {
                            Ok(_) => None,
                            Err(uerr) if is_terminal_patch_settled(&uerr) => None,
                            Err(uerr) => {
                                tracing::warn!(
                                    "marking background merge run {run_id_owned} failed: {uerr:#}; keeping local_runs row active for retry"
                                );
                                Some(PendingTerminalSync {
                                    server_state: RunState::Failed,
                                    local_state: LocalRunState::Failed,
                                    reason: Some(reason),
                                    outcome: None,
                                })
                            }
                        };
                        BgMergeResult {
                            local_state: LocalRunState::Failed,
                            check_self_restart,
                            pending_sync,
                            gh_auth_error,
                        }
                    }
                }
            });
            self.bg_merges.insert(
                run_id.clone(),
                BgMergeEntry {
                    task_id: task_id.clone(),
                    cost_units: claimed.run.cost_units,
                    handle,
                },
            );
            return ClaimedExecution::default();
        }

        let deployer = TrackingDeployer::new(Arc::clone(&self.upgrade_deployer));
        let resolved_merge_project: std::sync::Mutex<Option<(Option<String>, PathBuf)>> =
            std::sync::Mutex::new(None);
        let result = self
            .deterministic
            .execute_merge_with_detail_deployer(
                &board,
                task_id,
                &agent,
                &agent_client,
                &*self.gh,
                &deployer,
                |detail| {
                    let lease_repos = board_proto::lease_repos_from_history(&detail.history);
                    let resolved = project_for_target_repo_config(
                        &config_snapshot,
                        &board,
                        claimed.repo.as_deref(),
                        Some(&detail.task),
                        &lease_repos,
                    );
                    if let Some((ref rk, ref p)) = resolved
                        && let Ok(mut guard) = resolved_merge_project.lock()
                    {
                        *guard = Some((rk.clone(), p.clone()));
                    }
                    resolved
                        .map(|(_, p)| p)
                        .unwrap_or_else(|| home_root.clone())
                },
                &mut self.state.merges,
                now,
            )
            .await;

        let mut exec = ClaimedExecution::default();
        match result {
            Ok(outcome) => {
                self.clear_runner_auth_backoff(GH_AUTH_BACKOFF_KEY);
                // Record `MergeOutcome::Unclear` as `RunState::Succeeded` with structured
                // `{"status": "unclear", ...}` outcome (never `Failed`) so task-data errors
                // never trip `signal:runner:spawn_fail` alerts (`agent-board-699`).
                // Never pause `RunKind::Merge` globally on Deferred/Noop/Unclear: the server
                // enforces per-task cooldowns so other ready merges proceed immediately in the
                // same tick. Track `task_id` in `merge_deferred_this_tick` only as a local
                // fallback guard if an older server immediately re-offers the exact same
                // unchanged task.
                if outcome.is_deferred()
                    || matches!(
                        outcome,
                        MergeOutcome::Noop { .. }
                            | MergeOutcome::Unclear { .. }
                            | MergeOutcome::ReReviewRequested { .. }
                    )
                {
                    let stamp = self.client().task(task_id).await.ok().map(|d| {
                        (
                            d.task.updated_at,
                            d.notes.iter().map(|n| n.id).max().unwrap_or(0),
                        )
                    });
                    merge_deferred_this_tick.insert(task_id.clone(), stamp);
                }
                if matches!(outcome, MergeOutcome::MergedAndDone { .. }) {
                    let resolved = resolved_merge_project
                        .lock()
                        .ok()
                        .and_then(|mut guard| guard.take())
                        .or_else(|| {
                            project_for_target_repo_config(
                                &config_snapshot,
                                &board,
                                claimed.repo.as_deref(),
                                None,
                                &[],
                            )
                        });
                    let slug = resolved
                        .map(|(rk, p)| crate::worktree::repo_slug(rk.as_deref(), &p))
                        .unwrap_or_else(|| crate::worktree::repo_slug(None, &home_root));
                    if let Some(stashed) = self.worktrees.task_build_cache_candidate(&slug, task_id)
                    {
                        let baseline_stale = self
                            .worktrees
                            .baseline_build_cache_candidate(&slug)
                            .is_none_or(|base| base.updated_at < stashed.updated_at);
                        if baseline_stale {
                            let _ = self
                                .worktrees
                                .refresh_baseline_build_cache(
                                    &slug,
                                    &stashed.target_dir,
                                    "merged_task",
                                    task_id.as_str(),
                                    Some(task_id),
                                    now,
                                )
                                .await;
                        }
                    }
                    let _ = self.worktrees.remove_task_build_cache(&slug, task_id).await;
                }
                if let Some(pending) = finish_claimed_merge_run(
                    self.client(),
                    run_id,
                    &outcome,
                    claimed.run.outcome.as_ref(),
                    !claimed.conflict_keys.is_empty(),
                    now,
                )
                .await
                {
                    self.defer_local_run_terminal_sync(
                        run_id,
                        &pending,
                        true,
                        Some(local_run_from_claimed(claimed, LocalRunState::Running, now)),
                        now,
                    );
                } else {
                    let _ = self.db.update_local_run_state(
                        run_id.as_str(),
                        LocalRunState::Finished,
                        None,
                        now,
                    );
                }
                let _ = self.db.remove_resource(&format!("run:{run_id}"));
            }
            Err(err) => {
                let stamp = self.client().task(task_id).await.ok().map(|d| {
                    (
                        d.task.updated_at,
                        d.notes.iter().map(|n| n.id).max().unwrap_or(0),
                    )
                });
                merge_deferred_this_tick.insert(task_id.clone(), stamp);
                let detail = format!("{err:#}");
                let reason = if err
                    .chain()
                    .all(|c| c.downcast_ref::<ServerError>().is_none())
                    && is_gh_auth_error(&detail)
                {
                    let (until, trail_path) = self.record_runner_auth_backoff(
                        &board.slug,
                        Some(task_id),
                        Some(run_id),
                        GH_AUTH_BACKOFF_KEY,
                        &detail,
                        now,
                    );
                    exec.deferred_merge = true;
                    let trail_note = if trail_path.is_some() {
                        "; trail: state/daemon-drops.jsonl"
                    } else {
                        ""
                    };
                    format!(
                        "{detail} (gh auth backed off on {} until {}{trail_note})",
                        self.ctx.device,
                        until.to_rfc3339()
                    )
                } else {
                    detail
                };
                self.fail_claimed_run(claimed, &reason, now).await;
            }
        }
        if deployer.was_invoked() {
            self.self_restart_needed = true;
            self.maybe_trigger_self_restart(now).await;
        }
        exec
    }

    pub(super) async fn execute_claimed_housekeeping(
        &mut self,
        claimed: &ClaimedRun,
        local_run: &mut LocalRunRecord,
        now: Timestamp,
    ) -> ClaimedExecution {
        let run_id = &claimed.run.id;
        let Some(action) = claimed.housekeeping_action.as_ref() else {
            self.fail_claimed_run(claimed, "housekeeping run has no housekeeping_action", now)
                .await;
            return ClaimedExecution {
                deferred_housekeeping: true,
                ..ClaimedExecution::default()
            };
        };
        let agent = match self.ensure_dispatch_registered().await {
            Ok(agent) => agent,
            Err(err) => {
                self.fail_claimed_run(
                    claimed,
                    &format!("registering dispatch agent: {err:#}"),
                    now,
                )
                .await;
                return ClaimedExecution {
                    deferred_housekeeping: true,
                    ..ClaimedExecution::default()
                };
            }
        };
        if let Err(err) = self
            .transition_run_starting_to_running(run_id, Some(&agent), None, None)
            .await
        {
            self.fail_claimed_run(
                claimed,
                &format!("transitioning housekeeping run to running: {err:#}"),
                now,
            )
            .await;
            return ClaimedExecution {
                deferred_housekeeping: true,
                ..ClaimedExecution::default()
            };
        }
        local_run.runner = DETERMINISTIC_RUNNER_KIND.to_owned();
        local_run.state = LocalRunState::Running;
        local_run.updated_at = now;
        let _ = self.db.upsert_local_run(local_run);

        let agent_client = self.client().with_agent(Some(agent.clone()));
        let result = self
            .deterministic
            .execute_housekeeping(action, &agent, &agent_client, &self.state.workers)
            .await;
        let mut exec = ClaimedExecution::default();
        match result {
            Ok(outcome) => {
                if let HousekeepingOutcome::Opened { ref task_id, .. }
                | HousekeepingOutcome::Blocked { ref task_id, .. } = outcome
                {
                    if let Some(worker) = self.state.workers.remove(task_id)
                        && let Some(wt_id) = worker.worktree_id.as_deref()
                    {
                        self.cleanup_worktree(wt_id, now).await;
                    }
                    self.state.worker_skips.remove(task_id);
                    self.state.worker_retry.remove(task_id);
                    self.state.idle_notices.remove(task_id);
                } else {
                    exec.deferred_housekeeping = true;
                }
                let outcome_json = outcome.to_outcome_json();
                let update = UpdateRun {
                    state: Some(RunState::Succeeded),
                    outcome: Some(Some(outcome_json.clone())),
                    ..UpdateRun::default()
                };
                match self.client().update_run(run_id, &update).await {
                    Ok(_) => {
                        let _ = self.db.update_local_run_state(
                            run_id.as_str(),
                            LocalRunState::Finished,
                            None,
                            now,
                        );
                    }
                    Err(err) if is_terminal_patch_settled(&err) => {
                        let _ = self.db.update_local_run_state(
                            run_id.as_str(),
                            LocalRunState::Finished,
                            None,
                            now,
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            "marking housekeeping run {run_id} succeeded: {err:#}; keeping local_runs row active for retry"
                        );
                        self.defer_local_run_terminal_sync(
                            run_id,
                            &PendingTerminalSync {
                                server_state: RunState::Succeeded,
                                local_state: LocalRunState::Finished,
                                reason: None,
                                outcome: Some(outcome_json),
                            },
                            true,
                            Some(local_run_from_claimed(claimed, LocalRunState::Running, now)),
                            now,
                        );
                    }
                }
                let _ = self.db.remove_resource(&format!("run:{run_id}"));
            }
            Err(err) => {
                exec.deferred_housekeeping = true;
                self.fail_claimed_run(claimed, &format!("{err:#}"), now)
                    .await;
            }
        }
        exec
    }

    pub(super) async fn transition_run_starting_to_running(
        &self,
        run_id: &RunId,
        agent: Option<&AgentId>,
        branch: Option<&str>,
        cwd: Option<&str>,
    ) -> Result<board_proto::Run> {
        self.client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(RunState::Starting),
                    agent_id: agent.cloned().map(Some),
                    worktree_branch: branch.map(|b| Some(b.to_owned())),
                    cwd: cwd.map(|c| Some(c.to_owned())),
                    ..UpdateRun::default()
                },
            )
            .await?;
        self.client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(RunState::Running),
                    agent_id: agent.cloned().map(Some),
                    lease_ttl_secs: Some(RUN_LEASE_TTL_SECS_DEFAULT),
                    ..UpdateRun::default()
                },
            )
            .await
    }

    /// Persists a pending terminal server PATCH onto `local_runs` (keeping its `state`
    /// non-terminal so `reconcile_stale_local_runs` retries it on the next tick). When no
    /// `local_runs` row exists yet and `fallback_row` is provided, inserts a non-terminal row
    /// carrying the pending sync metadata.
    pub(super) fn defer_local_run_terminal_sync(
        &self,
        run_id: &RunId,
        pending: &PendingTerminalSync,
        clear_pid: bool,
        fallback_row: Option<LocalRunRecord>,
        now: Timestamp,
    ) {
        let Ok(pending_val) = serde_json::to_value(pending) else {
            return;
        };
        match self.db.record_local_run_pending_terminal_sync(
            run_id.as_str(),
            &pending_val,
            clear_pid,
            now,
        ) {
            Ok(true) => {}
            Ok(false) => {
                if let Some(mut rec) = fallback_row {
                    let mut obj = rec
                        .meta_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                        .and_then(|v| v.as_object().cloned())
                        .unwrap_or_default();
                    obj.insert("pending_terminal_sync".to_owned(), pending_val);
                    rec.meta_json = serde_json::to_string(&serde_json::Value::Object(obj)).ok();
                    if clear_pid {
                        rec.pid = None;
                        rec.process_identity = None;
                    }
                    rec.updated_at = now;
                    if let Err(err) = self.db.upsert_local_run(&rec) {
                        tracing::warn!(
                            "persisting fallback pending_terminal_sync row for {run_id}: {err:#}"
                        );
                    }
                }
            }
            Err(err) => {
                tracing::warn!("recording pending_terminal_sync for {run_id}: {err:#}");
            }
        }
    }

    pub(super) async fn cancel_stale_claimed_worker(
        &mut self,
        claimed: &ClaimedRun,
        cause: &str,
        subject: serde_json::Value,
        now: Timestamp,
    ) {
        let run_id = &claimed.run.id;
        let clipped = clip_run_reason(cause);
        self.record_drop(
            "worker_skipped_not_ready",
            Some(&claimed.board),
            claimed.task_id.as_ref(),
            None,
            &clipped,
            subject,
            now,
        );
        tracing::info!(
            "{}: {clipped}; cancelling claimed worker run {run_id}",
            claimed.board
        );
        match self
            .client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(RunState::Cancelled),
                    reason: Some(clipped.clone()),
                    ..UpdateRun::default()
                },
            )
            .await
        {
            Ok(_) => {
                let _ = self.db.update_local_run_state(
                    run_id.as_str(),
                    LocalRunState::Cancelled,
                    None,
                    now,
                );
            }
            Err(err) if is_terminal_patch_settled(&err) => {
                let _ = self.db.update_local_run_state(
                    run_id.as_str(),
                    LocalRunState::Cancelled,
                    None,
                    now,
                );
            }
            Err(err) => {
                tracing::warn!(
                    "cancelling stale worker run {run_id} on server: {err:#}; keeping local_runs row active for retry"
                );
                self.defer_local_run_terminal_sync(
                    run_id,
                    &PendingTerminalSync {
                        server_state: RunState::Cancelled,
                        local_state: LocalRunState::Cancelled,
                        reason: Some(clipped),
                        outcome: None,
                    },
                    true,
                    Some(local_run_from_claimed(claimed, LocalRunState::Intent, now)),
                    now,
                );
            }
        }
        let _ = self.db.remove_resource(&format!("run:{run_id}"));
    }

    /// Settles a managed worker run locally as `Cancelled` when the server already
    /// atomically cancelled it with `409 claim_refused` during `leased->starting` or
    /// `starting->running` (`agent-board-1019`, `agent-board-1056`), without sending a
    /// redundant `PATCH state=failed`, recording `llm_spawn_backoffs`, or stopping the pull
    /// tick.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn settle_server_cancelled_worker_run(
        &mut self,
        claimed: &ClaimedRun,
        local_run: &mut LocalRunRecord,
        transition: &str,
        agent: Option<&AgentId>,
        session_id: Option<&str>,
        err: &anyhow::Error,
        now: Timestamp,
    ) {
        let run_id = &claimed.run.id;
        let reason = clip_run_reason(&format!(
            "server auto-cancelled ineligible worker run {run_id} on {transition}: {err:#}"
        ));
        self.record_drop(
            "worker_server_auto_cancelled",
            Some(&claimed.board),
            claimed.task_id.as_ref(),
            agent,
            &reason,
            serde_json::json!({
                "run_id": run_id,
                "kind": claimed.run.kind,
                "runner": claimed.run.runner,
                "transition": transition,
                "error": format!("{err:#}"),
            }),
            now,
        );
        tracing::info!("{}: {reason}", claimed.board);
        local_run.state = LocalRunState::Cancelled;
        if let Some(sid) = session_id {
            local_run.session_id = Some(sid.to_owned());
        }
        local_run.updated_at = now;
        let _ = self.db.update_local_run_state(
            run_id.as_str(),
            LocalRunState::Cancelled,
            session_id,
            now,
        );
        let _ = self.db.remove_resource(&format!("run:{run_id}"));
        self.state.managed_runs.remove(run_id);
    }

    async fn cleanup_timed_out_llm_spawn(
        &mut self,
        claimed: &ClaimedRun,
        local_run: &LocalRunRecord,
        observed_task_stamp: Option<(Timestamp, i64)>,
        spawn_progress: &mut SpawnProgress,
        reconcile_deadline: Option<tokio::time::Instant>,
        now: Timestamp,
    ) -> ClaimedExecution {
        let run_id = &claimed.run.id;
        let had_spawned_handle = spawn_progress.handle.is_some();
        let phase_label = if had_spawned_handle {
            "post-spawn registration"
        } else {
            "pre-spawn preparation"
        };
        let reason = format!(
            "cancelled claimed {} run {run_id} ({}) after {phase_label} exceeded reconcile_budget ({}s with {}s cleanup margin)",
            run_kind_str(claimed.run.kind),
            claimed.run.runner,
            self.timing.reconcile_budget.as_secs(),
            SPAWN_CLEANUP_MARGIN.as_secs(),
        );
        tracing::warn!("{}: {reason}", claimed.board);
        // Trail Rule: record before tearing down local runner/worktree or cancelling server state.
        self.record_drop(
            "reconcile_budget_spawn_cancelled",
            Some(&claimed.board),
            claimed.task_id.as_ref(),
            spawn_progress
                .handle
                .as_ref()
                .and_then(|h| h.agent_id.as_ref()),
            &reason,
            serde_json::json!({
                "run_id": run_id,
                "kind": claimed.run.kind,
                "runner": claimed.run.runner,
                "local_state": local_run.state,
                "phase": phase_label,
                "spawned_session": spawn_progress.handle.as_ref().map(|h| h.native_id.as_str()),
                "worktree_id": spawn_progress.worktree_id.as_deref(),
                "reconcile_budget_secs": self.timing.reconcile_budget.as_secs(),
            }),
            now,
        );

        let initial_db_row = self.db.get_local_run(run_id.as_str()).ok().flatten();
        let handle = spawn_progress.handle.take().or_else(|| {
            let rec = initial_db_row.as_ref()?;
            let sid = rec.session_id.as_deref()?;
            let mut h = RunHandle::new(&rec.runner, sid);
            if let Some(wd) = &rec.worktree_path {
                h = h.with_workdir(wd);
            }
            Some(h)
        });
        let runner = spawn_progress.runner.take().or_else(|| {
            let kind = handle
                .as_ref()
                .map(|h| h.runner.as_str())
                .unwrap_or(claimed.run.runner.as_str());
            self.runners.resolve(Some(kind)).ok()
        });

        let mut runner_cancelled = false;
        if let (Some(runner), Some(handle)) = (runner.as_ref(), handle.as_ref()) {
            let cancel_budget = reconcile_deadline
                .map(|d| {
                    d.saturating_duration_since(tokio::time::Instant::now())
                        .min(Duration::from_secs(2))
                        .max(Duration::from_millis(200))
                })
                .unwrap_or(Duration::from_secs(2));
            match tokio::time::timeout(cancel_budget, runner.cancel(handle, &reason)).await {
                Ok(Ok(())) => {
                    self.invalidate_interactive_running_cache();
                    runner_cancelled = true;
                }
                Ok(Err(cancel_err)) => {
                    tracing::warn!(
                        "post-spawn timeout cancel of {} ({}) failed ({cancel_err:#})",
                        run_id,
                        handle.native_id
                    );
                    self.record_drop(
                        "pull_post_spawn_cancel_failed",
                        Some(&claimed.board),
                        claimed.task_id.as_ref(),
                        handle.agent_id.as_ref(),
                        &format!(
                            "could not cancel timed-out {} session {}: {cancel_err:#}",
                            handle.runner, handle.native_id
                        ),
                        serde_json::json!({
                            "run_id": run_id,
                            "native_id": handle.native_id,
                            "worktree_id": spawn_progress.worktree_id.as_deref(),
                            "reason": reason,
                        }),
                        now,
                    );
                }
                Err(_) => {
                    tracing::warn!(
                        "post-spawn timeout cancel of {} ({}) timed out after {}ms",
                        run_id,
                        handle.native_id,
                        cancel_budget.as_millis()
                    );
                    self.record_drop(
                        "pull_post_spawn_cancel_failed",
                        Some(&claimed.board),
                        claimed.task_id.as_ref(),
                        handle.agent_id.as_ref(),
                        &format!(
                            "cancelling timed-out {} session {} timed out after {}ms",
                            handle.runner,
                            handle.native_id,
                            cancel_budget.as_millis()
                        ),
                        serde_json::json!({
                            "run_id": run_id,
                            "native_id": handle.native_id,
                            "worktree_id": spawn_progress.worktree_id.as_deref(),
                            "reason": reason,
                        }),
                        now,
                    );
                }
            }
            let close_budget = reconcile_deadline
                .map(|d| {
                    d.saturating_duration_since(tokio::time::Instant::now())
                        .min(Duration::from_secs(1))
                        .max(Duration::from_millis(200))
                })
                .unwrap_or(Duration::from_secs(1));
            let _ = tokio::time::timeout(close_budget, runner.close(handle)).await;
        }

        // Re-check `daemon.db` for any persisted PID/process_identity (covers both post-spawn
        // timeout where `cancel()`/`close()` failed and mid-handshake `AcpRunner::spawn()` drops
        // after `persist_spawn_in_db`), terminate any lingering detached process group, and clear
        // `pid` while keeping the row non-terminal so `cancel_claimed_run_with_budget` can defer
        // a retryable `pending_terminal_sync` if the server PATCH fails transiently.
        let mut acp_process_gone = false;
        if let Ok(Some(rec)) = self.db.get_local_run(run_id.as_str()) {
            if rec.pid.is_some() {
                let guard_ctx = crate::process_identity::ProcessGuardContext {
                    home: &self.ctx.home,
                    now,
                    run_id: run_id.as_str(),
                    action: "reconcile_budget_spawn_cancelled",
                };
                let outcome = crate::acp_runner::terminate_detached_process_group(
                    rec.pid,
                    rec.process_identity.as_ref(),
                    Duration::from_millis(500),
                    &guard_ctx,
                )
                .await;
                if matches!(
                    outcome,
                    crate::acp_runner::TerminateDetachedOutcome::Signaled
                ) && let (Some(runner), Some(handle)) = (runner.as_ref(), handle.as_ref())
                {
                    let _ = tokio::time::timeout(Duration::from_millis(200), runner.close(handle))
                        .await;
                }
                if rec.runner == "acp" {
                    acp_process_gone = matches!(
                        outcome,
                        crate::acp_runner::TerminateDetachedOutcome::Signaled
                            | crate::acp_runner::TerminateDetachedOutcome::NotRunning
                            | crate::acp_runner::TerminateDetachedOutcome::RefusedMismatch
                    );
                }
            }
            let local_is_terminal = !matches!(
                rec.state,
                LocalRunState::Intent | LocalRunState::Starting | LocalRunState::Running
            );
            if rec.pid.is_some() || rec.process_identity.is_some() || local_is_terminal {
                let _ = self.db.update_local_run_runtime(
                    run_id.as_str(),
                    LocalRunState::Starting,
                    None,
                    None,
                    None,
                    true,
                    now,
                );
            }
        }

        let worktree_id = spawn_progress.worktree_id.take().or_else(|| {
            self.worktrees
                .store()
                .get(run_id.as_str())
                .ok()
                .flatten()
                .map(|r| r.id)
        });
        let teardown_confirmed = !had_spawned_handle || runner_cancelled || acp_process_gone;
        let patch_budget = reconcile_deadline.map(|d| {
            d.saturating_duration_since(tokio::time::Instant::now())
                .min(Duration::from_secs(3))
        });

        if teardown_confirmed {
            if let Some(wt_id) = worktree_id.as_deref() {
                self.cleanup_worktree(wt_id, now).await;
            }
            self.cancel_claimed_run_with_budget(claimed, &reason, patch_budget, now)
                .await;
        } else {
            if claimed.run.kind != RunKind::Command {
                self.llm_spawn_backoffs
                    .record_failure(claimed, observed_task_stamp, now);
            }
            self.fail_claimed_run_with_budget(claimed, &reason, patch_budget, now)
                .await;
        }
        ClaimedExecution {
            stop_pull_tick: true,
            ..ClaimedExecution::default()
        }
    }

    pub(super) async fn cancel_claimed_run(
        &mut self,
        claimed: &ClaimedRun,
        reason: &str,
        now: Timestamp,
    ) {
        self.cancel_claimed_run_with_budget(claimed, reason, None, now)
            .await;
    }

    pub(super) async fn cancel_claimed_run_with_budget(
        &mut self,
        claimed: &ClaimedRun,
        reason: &str,
        patch_budget: Option<Duration>,
        now: Timestamp,
    ) {
        let run_id = &claimed.run.id;
        let clipped = clip_run_reason(reason);
        let update = UpdateRun {
            state: Some(RunState::Cancelled),
            reason: Some(clipped.clone()),
            ..UpdateRun::default()
        };
        let patch_res = match patch_budget {
            Some(budget) if budget.is_zero() => Err(anyhow::anyhow!(
                "cleanup budget exhausted before cancel PATCH"
            )),
            Some(budget) => {
                match tokio::time::timeout(budget, self.client().update_run(run_id, &update)).await
                {
                    Ok(res) => res,
                    Err(_) => Err(anyhow::anyhow!(
                        "cancel PATCH timed out after {}ms",
                        budget.as_millis()
                    )),
                }
            }
            None => self.client().update_run(run_id, &update).await,
        };
        match patch_res {
            Ok(_) => {
                let _ = self.db.update_local_run_state(
                    run_id.as_str(),
                    LocalRunState::Cancelled,
                    None,
                    now,
                );
            }
            Err(err) if is_terminal_patch_settled(&err) => {
                let _ = self.db.update_local_run_state(
                    run_id.as_str(),
                    LocalRunState::Cancelled,
                    None,
                    now,
                );
            }
            Err(err) => {
                tracing::warn!(
                    "cancelling claimed run {run_id} on server: {err:#}; keeping local_runs row active for retry"
                );
                self.defer_local_run_terminal_sync(
                    run_id,
                    &PendingTerminalSync {
                        server_state: RunState::Cancelled,
                        local_state: LocalRunState::Cancelled,
                        reason: Some(clipped),
                        outcome: None,
                    },
                    true,
                    Some(local_run_from_claimed(claimed, LocalRunState::Intent, now)),
                    now,
                );
            }
        }
        let _ = self.db.remove_resource(&format!("run:{run_id}"));
    }

    pub(super) async fn fail_claimed_run(
        &mut self,
        claimed: &ClaimedRun,
        reason: &str,
        now: Timestamp,
    ) {
        self.fail_claimed_run_with_budget(claimed, reason, None, now)
            .await;
    }

    pub(super) async fn fail_claimed_run_with_budget(
        &mut self,
        claimed: &ClaimedRun,
        reason: &str,
        patch_budget: Option<Duration>,
        now: Timestamp,
    ) {
        let run_id = &claimed.run.id;
        let clipped = clip_run_reason(reason);
        self.record_drop(
            "pull_run_failed",
            Some(&claimed.board),
            claimed.task_id.as_ref(),
            None,
            &clipped,
            serde_json::json!({
                "run_id": run_id,
                "kind": claimed.run.kind,
                "runner": claimed.run.runner,
            }),
            now,
        );
        let update = UpdateRun {
            state: Some(RunState::Failed),
            reason: Some(clipped.clone()),
            ..UpdateRun::default()
        };
        let patch_res = match patch_budget {
            Some(budget) if budget.is_zero() => Err(anyhow::anyhow!(
                "cleanup budget exhausted before fail PATCH"
            )),
            Some(budget) => {
                match tokio::time::timeout(budget, self.client().update_run(run_id, &update)).await
                {
                    Ok(res) => res,
                    Err(_) => Err(anyhow::anyhow!(
                        "fail PATCH timed out after {}ms",
                        budget.as_millis()
                    )),
                }
            }
            None => self.client().update_run(run_id, &update).await,
        };
        match patch_res {
            Ok(_) => {
                let _ = self.db.update_local_run_state(
                    run_id.as_str(),
                    LocalRunState::Failed,
                    None,
                    now,
                );
            }
            Err(err) if is_terminal_patch_settled(&err) => {
                let _ = self.db.update_local_run_state(
                    run_id.as_str(),
                    LocalRunState::Failed,
                    None,
                    now,
                );
            }
            Err(err) => {
                tracing::warn!(
                    "marking failed run {run_id} on server: {err:#}; keeping local_runs row active for retry"
                );
                self.defer_local_run_terminal_sync(
                    run_id,
                    &PendingTerminalSync {
                        server_state: RunState::Failed,
                        local_state: LocalRunState::Failed,
                        reason: Some(clipped),
                        outcome: None,
                    },
                    true,
                    Some(local_run_from_claimed(claimed, LocalRunState::Intent, now)),
                    now,
                );
            }
        }
        let _ = self.db.remove_resource(&format!("run:{run_id}"));
        self.state.managed_runs.remove(run_id);
        let _ = self.enqueue_transcript_archive(run_id, Some(claimed.board.clone()), now);
    }
}
