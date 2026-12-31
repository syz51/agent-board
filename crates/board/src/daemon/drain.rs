//! Graceful self-restart, external deploy drain, and shutdown ACP preemption.

use super::*;

/// How long to pause claiming new runs after spawning a detached self-restart command while
/// waiting for launchd/systemd to send `SIGTERM`. If the daemon was started manually outside
/// a service manager and no `SIGTERM` arrives in this window, normal dispatch resumes.
pub(super) const SELF_RESTART_DRAIN_SECS: i64 = 15;

/// Maximum time `board watch` waits for in-flight ACP runs to finish (while pausing new
/// pull claims) before triggering a detached self-restart after a binary upgrade
/// (`agent-board-844`).
pub(super) const SELF_RESTART_ACP_DRAIN_SECS: i64 = 300;

/// Records `"preempted_on_stop": true` inside `rec.meta_json` so startup worktree GC on the
/// next daemon launch recognizes runs interrupted by [`Daemon::stop`] even after their server
/// PATCH has settled.
pub(super) fn mark_local_run_preempted_on_stop(rec: &mut LocalRunRecord) {
    let mut obj = rec
        .meta_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    obj.insert(
        "preempted_on_stop".to_owned(),
        serde_json::Value::Bool(true),
    );
    rec.meta_json = serde_json::to_string(&serde_json::Value::Object(obj)).ok();
}

/// Returns `true` when `rec` was finalized by [`Daemon::stop`] preemption (either directly via
/// `"preempted_on_stop": true` or via a queued `pending_terminal_sync` targeting `Preempted`).
pub(super) fn local_run_was_preempted_on_stop(rec: &LocalRunRecord) -> bool {
    let Some(raw) = rec.meta_json.as_deref() else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) else {
        return false;
    };
    if val
        .get("preempted_on_stop")
        .and_then(serde_json::Value::as_bool)
        == Some(true)
    {
        return true;
    }
    parse_pending_terminal_sync(Some(raw))
        .is_some_and(|pending| pending.server_state == RunState::Preempted)
}

/// Returns `true` when the installed `board` binary commit on disk is a known commit that
/// differs from this running daemon's build commit (so a graceful self-restart is needed).
pub(crate) fn should_self_restart(running_commit: &str, installed_commit: Option<&str>) -> bool {
    if running_commit.is_empty() || running_commit == "unknown" {
        return false;
    }
    match installed_commit {
        Some(installed) if !installed.is_empty() && installed != "unknown" => {
            installed != running_commit
        }
        _ => false,
    }
}

/// Injectable boundary for probing the installed `board` binary commit and triggering a
/// detached graceful self-restart of `board watch` after a deterministic after-merge deploy
/// completes `task_done` and marks its server run terminal.
pub trait SelfRestarter: Send + Sync {
    fn running_commit(&self) -> &str;
    fn installed_commit(&self) -> BoxFuture<'_, Option<String>>;
    fn trigger_restart(&self, running: &str, installed: &str) -> Result<()>;
}

/// Builds the detached `/bin/sh -c` script that reloads `board watch` on macOS.
///
/// Uses `launchctl bootout` + `launchctl bootstrap` when the LaunchAgent plist exists
/// so `launchd` drops any BTM-managed LWCR pinning the previous binary's `cdhash`
/// (plain `launchctl kickstart -k` reuses the stale LWCR and causes AMFI to SIGKILL
/// the newly signed `board` with `CODESIGNING` code 4, "Launch Constraint Violation").
/// Traps `TERM`/`HUP` so the detached helper survives `bootout` long enough to run
/// `bootstrap` after `launchd` finishes tearing down the old job.
#[cfg(any(target_os = "macos", test))]
pub(super) fn macos_self_restart_script(
    gui_domain: u32,
    label: &str,
    default_plist: Option<&Path>,
) -> String {
    let domain = format!("gui/{gui_domain}");
    let service = format!("{domain}/{label}");
    let plist_expr = match default_plist {
        Some(p) => format!("'{}'", p.display().to_string().replace('\'', "'\\''")),
        None => "''".to_string(),
    };
    format!(
        "trap '' TERM HUP; sleep 1; \
         service='{service}'; domain='{domain}'; plist={plist_expr}; \
         if [ ! -f \"$plist\" ]; then \
           printed=$(launchctl print \"$service\" 2>/dev/null | sed -n 's/^[[:space:]]*path = \\(.*\\.plist\\)$/\\1/p' | head -n 1 || true); \
           [ -z \"$printed\" ] || plist=\"$printed\"; \
         fi; \
         if [ -f \"$plist\" ]; then \
           launchctl bootout \"$service\" >/dev/null 2>&1 || true; \
           w=0; while [ $w -lt 25 ]; do launchctl print \"$service\" >/dev/null 2>&1 || break; sleep 0.2; w=$((w + 1)); done; \
           b=0; while [ $b -lt 5 ]; do launchctl bootstrap \"$domain\" \"$plist\" && exit 0; b=$((b + 1)); [ $b -lt 5 ] && sleep 0.5; done; \
           exit 1; \
         else \
           exec launchctl kickstart -k \"$service\"; \
         fi"
    )
}

/// Production [`SelfRestarter`] probing `board --version` on disk and triggering a detached
/// `launchctl bootout` + `launchctl bootstrap` (macOS, clearing stale BTM LWCR `cdhash` pins;
/// falling back to `launchctl kickstart -k` if no plist is found) or `systemctl --user restart`
/// (Linux).
#[derive(Debug, Clone, Default)]
pub struct RealSelfRestarter;

impl SelfRestarter for RealSelfRestarter {
    fn running_commit(&self) -> &str {
        crate::COMMIT
    }

    fn installed_commit(&self) -> BoxFuture<'_, Option<String>> {
        Box::pin(async move {
            tokio::task::spawn_blocking(crate::client::installed_commit)
                .await
                .ok()
                .flatten()
        })
    }

    fn trigger_restart(&self, _running: &str, _installed: &str) -> Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt as _;
            use std::process::Stdio;
            #[cfg(target_os = "macos")]
            let script = {
                let gui_domain = rustix::process::geteuid().as_raw();
                let default_plist = dirs::home_dir().map(|h| {
                    h.join("Library")
                        .join("LaunchAgents")
                        .join(format!("{}.plist", crate::install::LAUNCHD_LABEL))
                });
                macos_self_restart_script(
                    gui_domain,
                    crate::install::LAUNCHD_LABEL,
                    default_plist.as_deref(),
                )
            };
            #[cfg(not(target_os = "macos"))]
            let script = format!(
                "sleep 1; exec systemctl --user restart '{}'",
                crate::install::SYSTEMD_UNIT
            );
            let mut cmd = std::process::Command::new("/bin/sh");
            cmd.arg("-c")
                .arg(&script)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .process_group(0);
            let _child = cmd
                .spawn()
                .context("spawning detached self-restart helper")?;
            Ok(())
        }
        #[cfg(not(unix))]
        {
            anyhow::bail!("self-restart is only supported on Unix systems")
        }
    }
}

impl Daemon {
    /// Returns `true` while the daemon is draining in-flight ACP runs before a self-restart
    /// or external deploy restart (`POST /relay/drain`), or inside the brief post-restart
    /// drain window waiting for launchd/systemd to send `SIGTERM`. If no signal arrives within
    /// [`SELF_RESTART_DRAIN_SECS`] (e.g., when run manually outside a service manager), clears
    /// the drain window and resumes normal dispatch.
    pub(super) fn self_restart_draining(&mut self, now: Timestamp) -> bool {
        if self.self_restart_drain_started_at.is_some() {
            return true;
        }
        if self.drain.is_holding_claims(now, SELF_RESTART_DRAIN_SECS) {
            return true;
        }
        let Some(triggered_at) = self.self_restart_triggered_at else {
            return false;
        };
        if now - triggered_at < TimeDelta::seconds(SELF_RESTART_DRAIN_SECS) {
            return true;
        }
        tracing::warn!(
            "detached board watch self-restart did not terminate this process within {SELF_RESTART_DRAIN_SECS}s; resuming dispatch (restart board watch manually to run the upgraded binary)"
        );
        self.self_restart_triggered_at = None;
        false
    }

    pub(super) fn active_acp_run_ids(&self) -> Vec<RunId> {
        self.state
            .managed_runs
            .iter()
            .filter(|(_, r)| r.runner == "acp")
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Returns `true` when either a local self-restart drain or an external `/relay/drain`
    /// cycle is actively waiting for in-flight ACP runs to finish.
    pub(super) fn any_acp_drain_waiting(&self) -> bool {
        self.self_restart_drain_started_at.is_some() || self.drain.is_waiting_for_acp()
    }

    /// Checks in-memory runner status for every active ACP managed run without hitting the
    /// server API; returns `true` if at least one ACP run has transitioned out of a live state
    /// and should be reaped via [`Self::renew_runs`].
    pub(super) async fn any_acp_run_finished(&self, now: Timestamp) -> bool {
        let acp_runs: Vec<(RunId, ManagedRun)> = self
            .state
            .managed_runs
            .iter()
            .filter(|(_, r)| r.runner == "acp")
            .map(|(id, r)| (id.clone(), r.clone()))
            .collect();
        for (run_id, run) in acp_runs {
            let Some(native_id) = run.native_id.as_deref() else {
                continue;
            };
            let Ok(runner) = self.runners.resolve(Some(&run.runner)) else {
                continue;
            };
            let mut handle = RunHandle::new(&run.runner, native_id);
            if let Some(wd) = &run.worktree_path {
                handle = handle.with_workdir(wd);
            }
            if let Some(aid) = &run.agent_id {
                handle = handle.with_agent_id(aid.clone());
            }
            match tokio::time::timeout(self.timing.thread_check, runner.status(&handle)).await {
                Ok(Ok(status)) => {
                    let live = match status.state {
                        RunnerState::Starting
                        | RunnerState::Running
                        | RunnerState::WaitingExternal => status.runnable,
                        RunnerState::Idle if status.runnable => {
                            status.busy
                                || (status.runs.unwrap_or(0) == 0
                                    && now - run.started_at < RUN_START_GRACE)
                        }
                        _ => false,
                    };
                    if !live {
                        return true;
                    }
                }
                Ok(Err(err)) => {
                    tracing::debug!("drain poll status check for ACP run {run_id}: {err:#}");
                }
                Err(_) => {}
            }
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_drain_event(
        &self,
        trigger: &str,
        reason: Option<&str>,
        outcome: &str,
        running: &str,
        installed: &str,
        waited_secs: i64,
        timeout_secs: i64,
        remaining_acp_runs: &[RunId],
        now: Timestamp,
    ) -> bool {
        let remaining_worker_runs: Vec<&RunId> = remaining_acp_runs
            .iter()
            .filter(|rid| {
                self.state
                    .managed_runs
                    .get(*rid)
                    .is_some_and(|r| r.kind == RunKind::Worker)
            })
            .collect();
        let mut entry = serde_json::json!({
            "at": now.to_rfc3339(),
            "device": self.ctx.device,
            "trigger": trigger,
            "outcome": outcome,
            "running_commit": running,
            "installed_commit": installed,
            "waited_secs": waited_secs,
            "timeout_secs": timeout_secs,
            "remaining_acp_runs": remaining_acp_runs,
            "remaining_worker_runs": remaining_worker_runs,
        });
        if let Some(reason) = reason {
            entry["reason"] = serde_json::Value::String(reason.to_owned());
        }
        let path = self.ctx.home.state_dir().join("self-restart-drains.jsonl");
        let write_res = (|| -> std::io::Result<()> {
            let line = serde_json::to_string(&entry)
                .map_err(|err| std::io::Error::other(err.to_string()))?;
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)?;
            use std::io::Write as _;
            writeln!(file, "{line}")
        })();
        if let Err(err) = write_res {
            tracing::warn!(
                "writing Trail Rule drain record to {}: {err:#}",
                path.display()
            );
            return false;
        }
        true
    }

    /// Evaluates an active external deploy drain requested via `POST /relay/drain`: records
    /// Trail Rule entries (`started`/`drained`/`timeout`) in `$BOARD_HOME/state/self-restart-drains.jsonl`,
    /// saves daemon state once drained or timed out, and notifies the HTTP waiter on `hook.sock`.
    pub(crate) async fn check_external_drain(&mut self, now: Timestamp) {
        let Some(snap) = self.drain.snapshot() else {
            return;
        };
        if snap.drained_at.is_some() || snap.timed_out_at.is_some() {
            let _ = self.drain.is_holding_claims(now, SELF_RESTART_DRAIN_SECS);
            return;
        }
        let active_acp = self.active_acp_run_ids();
        let active_acp_strings: Vec<String> =
            active_acp.iter().map(|id| id.as_str().to_owned()).collect();
        let waited_secs = (now - snap.started_at).num_seconds().max(0);
        let running = self.self_restarter.running_commit().to_owned();
        let installed = match snap.target_commit {
            Some(ref commit) => commit.clone(),
            None => self
                .self_restarter
                .installed_commit()
                .await
                .unwrap_or_else(|| "unknown".to_owned()),
        };

        if active_acp.is_empty() {
            let recorded = self.record_drain_event(
                "external_drain",
                Some(&snap.reason),
                "drained",
                &running,
                &installed,
                waited_secs,
                snap.timeout_secs,
                &[],
                now,
            );
            if let Err(err) = self.save_at(now) {
                tracing::warn!("saving daemon state after external drain: {err:#}");
            }
            if waited_secs > 0 {
                tracing::info!(
                    "external deploy drain ({}) completed in {waited_secs}s; ready for restart to {installed}",
                    snap.reason
                );
            } else {
                tracing::info!(
                    "external deploy drain ({}) has no active ACP runs; holding new claims briefly for restart to {installed}",
                    snap.reason
                );
            }
            self.drain.finish(
                snap.epoch,
                crate::relay::DrainOutcome::Drained,
                Vec::new(),
                recorded,
                now,
            );
            return;
        }

        if waited_secs >= snap.timeout_secs {
            tracing::warn!(
                "external deploy drain ({}) timed out after {waited_secs}s (limit {}s) with {} active ACP run(s) remaining; ready for restart to {installed}",
                snap.reason,
                snap.timeout_secs,
                active_acp.len()
            );
            let recorded = self.record_drain_event(
                "external_drain",
                Some(&snap.reason),
                "timeout",
                &running,
                &installed,
                waited_secs,
                snap.timeout_secs,
                &active_acp,
                now,
            );
            if let Err(err) = self.save_at(now) {
                tracing::warn!("saving daemon state after external drain timeout: {err:#}");
            }
            self.drain.finish(
                snap.epoch,
                crate::relay::DrainOutcome::TimedOut,
                active_acp_strings,
                recorded,
                now,
            );
            return;
        }

        if !snap.started_recorded {
            // Trail Rule ("Record before you act"): persist the drain hold before holding
            // claims or asking the caller to wait.
            if !self.record_drain_event(
                "external_drain",
                Some(&snap.reason),
                "started",
                &running,
                &installed,
                waited_secs,
                snap.timeout_secs,
                &active_acp,
                now,
            ) {
                tracing::warn!(
                    "skipping external deploy drain hold because Trail Rule record could not be written"
                );
                self.drain.finish(
                    snap.epoch,
                    crate::relay::DrainOutcome::RecordFailed,
                    active_acp_strings,
                    false,
                    now,
                );
                return;
            }
            tracing::info!(
                "external deploy drain ({}) requested for {installed}; pausing new claims to drain {} active ACP run(s) (limit {}s)",
                snap.reason,
                active_acp.len(),
                snap.timeout_secs
            );
        }
        self.drain
            .record_progress(snap.epoch, true, active_acp_strings);
    }

    /// When a deterministic after-merge deploy or LLM review/after-merge run finishes, probes
    /// the installed `board` binary on disk and triggers a detached graceful self-restart ONLY
    /// if the installed binary commit changed from this running process's build commit, no
    /// background deploys remain in flight, no external deploy drain (`POST /relay/drain`) owns
    /// the restart (active or in its post-drain hold window), and active ACP runs have drained
    /// (or hit the bounded [`SELF_RESTART_ACP_DRAIN_SECS`] timeout, with a Trail Rule record).
    pub(super) async fn maybe_trigger_self_restart(&mut self, now: Timestamp) {
        if (!self.self_restart_needed && self.self_restart_drain_started_at.is_none())
            || !self.bg_merges.is_empty()
        {
            return;
        }
        if self.drain.is_holding_claims(now, SELF_RESTART_DRAIN_SECS) {
            tracing::debug!(
                "deferring detached board watch self-restart while an external deploy drain owns restart"
            );
            return;
        }
        if let Some(triggered_at) = self.self_restart_triggered_at {
            if now - triggered_at < TimeDelta::seconds(SELF_RESTART_DRAIN_SECS) {
                return;
            }
            self.self_restart_triggered_at = None;
        }
        let running = self.self_restarter.running_commit().to_owned();
        let installed = self.self_restarter.installed_commit().await;
        if !should_self_restart(&running, installed.as_deref()) {
            self.self_restart_needed = false;
            self.self_restart_drain_started_at = None;
            tracing::debug!(
                "self-restart check found no binary change (running={running}, installed={}); skipping self-restart",
                installed.as_deref().unwrap_or("unknown")
            );
            return;
        }
        let installed = installed.unwrap_or_default();
        let active_acp = self.active_acp_run_ids();
        if !active_acp.is_empty() {
            let drain_started = match self.self_restart_drain_started_at {
                Some(started) => started,
                None => {
                    // Trail Rule ("Record before you act"): persist the drain hold before
                    // pausing pull claims.
                    if !self.record_drain_event(
                        "self_restart",
                        None,
                        "started",
                        &running,
                        &installed,
                        0,
                        SELF_RESTART_ACP_DRAIN_SECS,
                        &active_acp,
                        now,
                    ) {
                        tracing::warn!(
                            "skipping pre-restart ACP drain hold because Trail Rule record could not be written"
                        );
                        return;
                    }
                    self.self_restart_drain_started_at = Some(now);
                    tracing::info!(
                        "installed board commit {installed} differs from running {running}; pausing new claims to drain {} active ACP run(s) (limit {SELF_RESTART_ACP_DRAIN_SECS}s)",
                        active_acp.len()
                    );
                    return;
                }
            };
            let waited_secs = (now - drain_started).num_seconds().max(0);
            if waited_secs < SELF_RESTART_ACP_DRAIN_SECS {
                return;
            }
            tracing::warn!(
                "pre-restart ACP drain timed out after {waited_secs}s with {} active ACP run(s) still running; proceeding with self-restart to {installed}",
                active_acp.len()
            );
            let _ = self.record_drain_event(
                "self_restart",
                None,
                "timeout",
                &running,
                &installed,
                waited_secs,
                SELF_RESTART_ACP_DRAIN_SECS,
                &active_acp,
                now,
            );
        } else if let Some(drain_started) = self.self_restart_drain_started_at {
            let waited_secs = (now - drain_started).num_seconds().max(0);
            tracing::info!(
                "pre-restart ACP drain completed in {waited_secs}s; proceeding with self-restart to {installed}"
            );
            let _ = self.record_drain_event(
                "self_restart",
                None,
                "drained",
                &running,
                &installed,
                waited_secs,
                SELF_RESTART_ACP_DRAIN_SECS,
                &[],
                now,
            );
        }
        self.self_restart_needed = false;
        self.self_restart_drain_started_at = None;
        if let Err(err) = self.save() {
            tracing::warn!("saving daemon state before self-restart: {err:#}");
        }
        tracing::info!(
            "installed board commit {installed} differs from running {running} after deploy; triggering detached graceful self-restart"
        );
        match self.self_restarter.trigger_restart(&running, &installed) {
            Ok(()) => {
                self.self_restart_triggered_at = Some(now);
            }
            Err(err) => {
                tracing::warn!(
                    "triggering detached graceful self-restart for commit {installed} failed: {err:#}; restart board watch manually"
                );
            }
        }
    }

    /// Sends a terminal `PATCH /v1/runs/{id}` transition for `run_id`, resolving state skew
    /// via [`choose_valid_terminal`] (or backfilling missing token usage when the server run
    /// is already terminal).
    ///
    /// Returns `Ok(final_server_state)` when settled on the server (including `404 NotFound`
    /// or already-terminal), or `Err(err)` on transient failures that should be deferred via
    /// [`Self::defer_local_run_terminal_sync`].
    pub(super) async fn patch_run_terminal(
        &self,
        run_id: &RunId,
        expected_from: RunState,
        desired_state: RunState,
        reason: Option<String>,
        collected_usage: Option<RunTokenUsage>,
    ) -> Result<RunState> {
        let reason = reason.as_deref().map(clip_run_reason);
        let initial_state =
            choose_valid_terminal(expected_from, desired_state).unwrap_or(desired_state);
        let outcome_val = collected_usage.map(|usage| usage.to_outcome_json());
        match self
            .client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(initial_state),
                    reason: reason.clone(),
                    outcome: outcome_val.clone().map(Some),
                    ..UpdateRun::default()
                },
            )
            .await
        {
            Ok(updated) => Ok(updated.state),
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => Ok(initial_state),
            Err(err) if error_code(&err) == Some(ErrorCode::InvalidTransition) => {
                match self.client().get_run(run_id).await {
                    Ok(srv) if srv.state.is_terminal() => {
                        if let Some(usage) = collected_usage {
                            self.patch_missing_run_tokens(
                                run_id,
                                Some(srv.outcome.as_ref()),
                                usage,
                            )
                            .await;
                        }
                        Ok(srv.state)
                    }
                    Ok(srv) => {
                        let Some(fallback_state) = choose_valid_terminal(srv.state, desired_state)
                        else {
                            return Ok(srv.state);
                        };
                        let outcome = collected_usage
                            .map(|usage| Some(usage.merge_into_outcome_json(srv.outcome.as_ref())));
                        match self
                            .client()
                            .update_run(
                                run_id,
                                &UpdateRun {
                                    state: Some(fallback_state),
                                    reason,
                                    outcome,
                                    ..UpdateRun::default()
                                },
                            )
                            .await
                        {
                            Ok(updated) => Ok(updated.state),
                            Err(retry_err)
                                if error_code(&retry_err) == Some(ErrorCode::NotFound) =>
                            {
                                Ok(fallback_state)
                            }
                            Err(retry_err)
                                if error_code(&retry_err) == Some(ErrorCode::InvalidTransition) =>
                            {
                                if let Some(usage) = collected_usage {
                                    self.patch_missing_run_tokens(run_id, None, usage).await;
                                }
                                Ok(fallback_state)
                            }
                            Err(retry_err) => Err(retry_err),
                        }
                    }
                    Err(get_err) if error_code(&get_err) == Some(ErrorCode::NotFound) => {
                        Ok(initial_state)
                    }
                    Err(get_err) => Err(get_err),
                }
            }
            Err(err) => Err(err),
        }
    }

    /// Finalizes all in-flight ACP runs tracked in `managed_runs` on graceful daemon shutdown
    /// (`Daemon::stop`): tears down local child processes, preserves cumulative partial token
    /// usage (in-memory or from the ACP transcript JSONL), writes a Trail Rule record before
    /// mutating server/local state, transitions runs to `preempted` (or `orphaned` via
    /// [`choose_valid_terminal`]) on the server and `orphaned` in `daemon.db` (deferring
    /// `pending_terminal_sync` if the server is unreachable or the stop budget expires), and
    /// leaves non-ACP (e.g. T3) runs intact across the restart.
    pub(super) async fn finalize_in_flight_acp_runs_on_stop(
        &mut self,
        now: Timestamp,
        deadline: tokio::time::Instant,
    ) {
        let acp_run_ids = self.active_acp_run_ids();
        if acp_run_ids.is_empty() {
            return;
        }

        struct PreparedStopRun {
            run_id: RunId,
            run: ManagedRun,
            runner: Option<Arc<dyn Runner>>,
            handle: Option<RunHandle>,
            expected_from: RunState,
            target_server_state: RunState,
            reason: String,
            collected_usage: Option<RunTokenUsage>,
            local_pid: Option<u32>,
            local_identity: Option<crate::process_identity::ProcessIdentity>,
        }

        // Phase 1 (write-ahead, local-only): record Trail Rule drops, persist
        // `pending_terminal_sync(Preempted)` + `preempted_on_stop: true` into `daemon.db`,
        // and remove every in-flight ACP run from `watch_state.managed_runs` BEFORE tearing
        // down child processes or attempting network PATCHes. On hosts with tight shutdown
        // timeouts (e.g. Omarchy's 2s `DefaultTimeoutStopSec` when `tailscaled` stops before
        // `user@.service`), `SIGKILL` can arrive mid-`runner.close()` or mid-PATCH; persisting
        // write-ahead first guarantees startup `reconcile_stale_local_runs` replays `Preempted`
        // (with partial token usage) rather than misclassifying the run as `Orphaned`.
        let mut prepared = Vec::with_capacity(acp_run_ids.len());
        for run_id in acp_run_ids {
            let Some(run) = self.state.managed_runs.get(&run_id).cloned() else {
                continue;
            };
            let runner = self.runners.resolve(Some(&run.runner)).ok();
            let handle = run.native_id.as_deref().map(|native_id| {
                let mut h = RunHandle::new(&run.runner, native_id);
                if let Some(wd) = &run.worktree_path {
                    h = h.with_workdir(wd);
                }
                if let Some(aid) = &run.agent_id {
                    h = h.with_agent_id(aid.clone());
                }
                h
            });

            // Collect partial token usage before closing the runner removes the in-memory slot.
            let runner_usage =
                if let (Some(runner), Some(handle)) = (runner.as_ref(), handle.as_ref()) {
                    runner
                        .collect_token_usage(handle)
                        .await
                        .filter(RunTokenUsage::is_non_zero)
                } else {
                    None
                };
            let collected_usage = match runner_usage {
                Some(usage) => Some(usage),
                None => {
                    self.collect_local_run_tokens(
                        &run_id,
                        &run.runner,
                        run.native_id.as_deref(),
                        run.agent_id.as_ref(),
                        Some(run.started_at),
                        Some(now),
                    )
                    .await
                }
            };
            let expected_from = if run.waiting_external {
                RunState::WaitingExternal
            } else {
                RunState::Running
            };
            let target_server_state = choose_valid_terminal(expected_from, RunState::Preempted)
                .unwrap_or(RunState::Orphaned);
            let reason = clip_run_reason(&format!(
                "daemon stopping on {}: interrupted in-flight ACP run {run_id}",
                self.ctx.device
            ));
            let outcome_val = collected_usage.map(|usage| usage.to_outcome_json());

            // Trail Rule ("Record before you act"): persist drop record before tearing down
            // the local child process or mutating server/daemon.db state.
            self.record_drop(
                "daemon_stop_acp_preempted",
                Some(&run.board),
                run.task_id.as_ref(),
                run.agent_id.as_ref(),
                &reason,
                serde_json::json!({
                    "run_id": run_id,
                    "kind": run.kind,
                    "runner": run.runner,
                    "native_id": run.native_id,
                    "target_state": target_server_state,
                    "outcome": outcome_val,
                }),
                now,
            );

            let (local_pid, local_identity) = self
                .db
                .get_local_run(run_id.as_str())
                .ok()
                .flatten()
                .map(|rec| (rec.pid, rec.process_identity))
                .unwrap_or((None, None));

            let mut fallback = local_run_from_managed(&run, now);
            mark_local_run_preempted_on_stop(&mut fallback);
            self.defer_local_run_terminal_sync(
                &run_id,
                &PendingTerminalSync {
                    server_state: target_server_state,
                    local_state: LocalRunState::Orphaned,
                    reason: Some(reason.clone()),
                    outcome: outcome_val,
                },
                false,
                Some(fallback),
                now,
            );
            if let Ok(Some(mut rec)) = self.db.get_local_run(run_id.as_str()) {
                mark_local_run_preempted_on_stop(&mut rec);
                let _ = self.db.upsert_local_run(&rec);
            }
            let _ = self.db.remove_resource(&format!("run:{run_id}"));
            self.state.managed_runs.remove(&run_id);

            prepared.push(PreparedStopRun {
                run_id,
                run,
                runner,
                handle,
                expected_from,
                target_server_state,
                reason,
                collected_usage,
                local_pid,
                local_identity,
            });
        }
        self.sync_resource_ledger(now);
        // Persist removal of all preempted runs before slow child teardown or network calls so
        // an early SIGKILL cannot leave them in `watch_state.managed_runs` and cause startup
        // `renew_runs` to misclassify them as `Orphaned`.
        if let Err(err) = self.save_at(now) {
            tracing::warn!(
                "saving daemon state after write-ahead preemption of in-flight ACP runs: {err:#}"
            );
        }

        // Phase 2: tear down child processes cleanly and deliver best-effort server PATCHes
        // and forced-shutdown Trail Rule notes within the remaining stop budget.
        for item in prepared {
            let PreparedStopRun {
                run_id,
                run,
                runner,
                handle,
                expected_from,
                target_server_state,
                reason,
                mut collected_usage,
                local_pid,
                local_identity,
            } = item;

            // Stop the child process cleanly within a bounded share of the remaining stop budget.
            let mut closed_cleanly = false;
            if let (Some(runner), Some(handle)) = (runner.as_ref(), handle.as_ref()) {
                let close_budget = deadline
                    .saturating_duration_since(tokio::time::Instant::now())
                    .min(Duration::from_secs(2));
                // Even when the stop budget is already exhausted, briefly poll `close()` first so
                // the runner drops its supervisor control channel before any fallback process-group
                // kill (avoiding a race where the supervisor treats EOF as Failed).
                let initial_budget = close_budget.max(Duration::from_millis(50));
                closed_cleanly = tokio::time::timeout(initial_budget, runner.close(handle))
                    .await
                    .is_ok();
            }
            if !closed_cleanly && local_pid.is_some() {
                let guard_ctx = crate::process_identity::ProcessGuardContext {
                    home: &self.ctx.home,
                    now,
                    run_id: run_id.as_str(),
                    action: "daemon_stop_acp_preempted",
                };
                if matches!(
                    crate::acp_runner::terminate_detached_process_group(
                        local_pid,
                        local_identity.as_ref(),
                        Duration::from_millis(80),
                        &guard_ctx,
                    )
                    .await,
                    crate::acp_runner::TerminateDetachedOutcome::Signaled
                ) && let (Some(runner), Some(handle)) = (runner.as_ref(), handle.as_ref())
                {
                    let _ = tokio::time::timeout(Duration::from_millis(200), runner.close(handle))
                        .await;
                }
            }

            // Re-check local transcript JSONL after child teardown in case final usage flushed
            // during exit.
            if collected_usage.is_none() {
                collected_usage = self
                    .collect_local_run_tokens(
                        &run_id,
                        &run.runner,
                        run.native_id.as_deref(),
                        run.agent_id.as_ref(),
                        Some(run.started_at),
                        Some(now),
                    )
                    .await;
            }
            let outcome_val = collected_usage.map(|usage| usage.to_outcome_json());

            let patch_budget = deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .min(Duration::from_secs(3));
            let patch_outcome = if patch_budget.is_zero() {
                Err(anyhow::anyhow!("stop budget exhausted before server PATCH"))
            } else {
                match tokio::time::timeout(
                    patch_budget,
                    self.patch_run_terminal(
                        &run_id,
                        expected_from,
                        RunState::Preempted,
                        Some(reason.clone()),
                        collected_usage,
                    ),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_) => Err(anyhow::anyhow!(
                        "server PATCH timed out after {}ms during daemon stop",
                        patch_budget.as_millis()
                    )),
                }
            };

            match patch_outcome {
                Ok(_) => {
                    let mut rec = self
                        .db
                        .get_local_run(run_id.as_str())
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| local_run_from_managed(&run, now));
                    rec.state = LocalRunState::Orphaned;
                    rec.pid = None;
                    rec.process_identity = None;
                    if rec.worktree_path.is_none() {
                        rec.worktree_path = run.worktree_path.clone();
                    }
                    rec.updated_at = now;
                    // Clear the now-settled `pending_terminal_sync` while keeping
                    // `preempted_on_stop: true` for startup worktree GC.
                    if let Some(raw) = rec.meta_json.as_deref()
                        && let Ok(mut val) = serde_json::from_str::<serde_json::Value>(raw)
                        && let Some(obj) = val.as_object_mut()
                    {
                        obj.remove("pending_terminal_sync");
                        rec.meta_json = serde_json::to_string(&val).ok();
                    }
                    mark_local_run_preempted_on_stop(&mut rec);
                    let _ = self.db.upsert_local_run(&rec);
                }
                Err(err) => {
                    tracing::warn!(
                        "preempting in-flight ACP run {run_id} on server during stop: {err:#}; persisting pending_terminal_sync for next startup"
                    );
                    let mut fallback = local_run_from_managed(&run, now);
                    mark_local_run_preempted_on_stop(&mut fallback);
                    self.defer_local_run_terminal_sync(
                        &run_id,
                        &PendingTerminalSync {
                            server_state: target_server_state,
                            local_state: LocalRunState::Orphaned,
                            reason: Some(reason.clone()),
                            outcome: outcome_val,
                        },
                        true,
                        Some(fallback),
                        now,
                    );
                    if target_server_state != RunState::Preempted
                        && let Ok(Some(mut rec)) = self.db.get_local_run(run_id.as_str())
                    {
                        mark_local_run_preempted_on_stop(&mut rec);
                        let _ = self.db.upsert_local_run(&rec);
                    }
                }
            }
            // Enqueue transcript archiving only AFTER Phase 2 child teardown completes so the
            // SHA-256 hash and uploaded file include all trailing lines flushed during exit
            // (`agent-board-1210`). If SIGKILL interrupts Phase 2 before this line, startup
            // `reconcile_orphaned_transcripts` discovers the terminal run and archives it.
            let _ = self.enqueue_transcript_archive(&run_id, Some(run.board.clone()), now);

            if let Some(ref task_id) = run.task_id {
                let note_budget = deadline
                    .saturating_duration_since(tokio::time::Instant::now())
                    .min(Duration::from_secs(1));
                if !note_budget.is_zero() {
                    let kind_label = run_kind_label(run.kind);
                    let branch_part = run
                        .branch
                        .as_deref()
                        .map(str::trim)
                        .filter(|b| !b.is_empty())
                        .map(|b| format!(" on branch `{b}`"))
                        .unwrap_or_default();
                    let note_text = format!(
                        "{FORCED_SHUTDOWN_TRAIL_PREFIX} in-flight managed {kind_label} run {run_id}{branch_part} -> {} on {} at {} (trail: state/daemon-drops.jsonl): {reason}",
                        run_state_label(target_server_state),
                        self.ctx.device,
                        now.to_rfc3339(),
                    );
                    let dispatch_agent = self.dispatch_agent();
                    let agent_client = self.client().with_agent(Some(dispatch_agent.clone()));
                    match tokio::time::timeout(
                        note_budget,
                        add_note(
                            &agent_client,
                            task_id,
                            &dispatch_agent,
                            NoteKind::Note,
                            note_text,
                        ),
                    )
                    .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => tracing::warn!(
                            "recording forced-shutdown Trail Rule note on {task_id} for {run_id}: {err:#}"
                        ),
                        Err(_) => tracing::warn!(
                            "timed out recording forced-shutdown Trail Rule note on {task_id} for {run_id}"
                        ),
                    }
                }
            }
        }
    }

    /// Finalizes in-flight ACP runs, sends what is queued within [`Timing::stop_budget`], and
    /// saves the state before exiting. A flush cut short, here or by the stop request, loses
    /// nothing still queued; lines it was sending count as maybe delivered, to be looked for
    /// in the thread.
    pub async fn stop(&mut self) -> Result<()> {
        tracing::info!("stopping");
        self.note_cut_sends();
        let budget = self.timing.stop_budget;
        let deadline = tokio::time::Instant::now() + budget;
        let now = (self.clock)();
        self.finalize_in_flight_acp_runs_on_stop(now, deadline)
            .await;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero()
            || tokio::time::timeout(remaining, self.flush(now))
                .await
                .is_err()
        {
            tracing::warn!(
                "stopping: sending the queued wake-ups took over {}s; the rest wait for the next start",
                budget.as_secs()
            );
            self.note_cut_sends();
        }
        self.save()
    }

    /// Logs the sends a cut-short flush left unsettled: they may have been delivered, so
    /// each stays recorded as unsure ([`Daemon::mark_unsure`]) for a flush to look for.
    pub(super) fn note_cut_sends(&mut self) {
        for agent in std::mem::take(&mut self.sending) {
            tracing::warn!(
                "waking {agent}: stopped while sending; T3 may have delivered it, so it is looked for in the thread unless its lines were sent twice already"
            );
        }
    }
}
