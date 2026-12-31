//! Managed run lease renewal, stale local run recovery, local agent reconciliation, and pruning.

use super::*;

impl Daemon {
    /// Checks every active pull-claimed [`ManagedRun`] via [`Runner::status`]:
    /// - still live (`starting | running | waiting_external | idle` and `runnable`): renews
    ///   its server lease (`lease_ttl_secs = 180`) via `PATCH /v1/runs/{id}`;
    /// - ended/failed/cancelled/gone: transitions the server `Run` to `succeeded`/`failed`/
    ///   `cancelled`, updates `daemon.db`, frees `resource_ledger`, and cleans up worktrees.
    pub async fn renew_runs(&mut self, now: Timestamp) -> Result<()> {
        // Reap any finished background deterministic after-merge deploy tasks first.
        let finished_bg: Vec<RunId> = self
            .bg_merges
            .iter()
            .filter(|(_, bg)| bg.handle.is_finished())
            .map(|(id, _)| id.clone())
            .collect();
        for run_id in finished_bg {
            if let Some(BgMergeEntry {
                task_id, handle, ..
            }) = self.bg_merges.remove(&run_id)
            {
                let bg = handle.await.unwrap_or(BgMergeResult {
                    local_state: LocalRunState::Failed,
                    check_self_restart: false,
                    pending_sync: Some(PendingTerminalSync {
                        server_state: RunState::Failed,
                        local_state: LocalRunState::Failed,
                        reason: Some("background after-merge-deploy task panicked".to_owned()),
                        outcome: None,
                    }),
                    gh_auth_error: None,
                });
                if let Some(detail) = bg.gh_auth_error.as_deref() {
                    let board = task_id.board();
                    let _ = self.record_runner_auth_backoff(
                        &board,
                        Some(&task_id),
                        Some(&run_id),
                        GH_AUTH_BACKOFF_KEY,
                        detail,
                        now,
                    );
                } else if bg.local_state == LocalRunState::Finished {
                    self.clear_runner_auth_backoff(GH_AUTH_BACKOFF_KEY);
                }
                if let Some(pending) = bg.pending_sync {
                    self.defer_local_run_terminal_sync(&run_id, &pending, true, None, now);
                } else {
                    let _ =
                        self.db
                            .update_local_run_state(run_id.as_str(), bg.local_state, None, now);
                }
                let _ = self.db.remove_resource(&format!("run:{run_id}"));
                self.state.merges.remove(&task_id);
                if bg.check_self_restart {
                    self.self_restart_needed = true;
                }
            }
        }

        enum RenewOutcome {
            Skipped,
            Renewed {
                run_id: RunId,
                updated: board_proto::Run,
            },
            RenewError {
                run_id: RunId,
                err: anyhow::Error,
            },
            ServerTerminal {
                run_id: RunId,
                run: ManagedRun,
                runner: Arc<dyn Runner>,
                handle: RunHandle,
                workdir: Option<PathBuf>,
                err: anyhow::Error,
            },
            Ended {
                run_id: RunId,
                run: ManagedRun,
                runner: Arc<dyn Runner>,
                handle: RunHandle,
                status: crate::runner::RunnerStatus,
                paused_cancel_reason: Option<String>,
            },
        }

        let mut probe_jobs = Vec::with_capacity(self.state.managed_runs.len());
        for (run_id, run) in &self.state.managed_runs {
            let Some(native_id) = run.native_id.clone() else {
                continue;
            };
            let runner = match self.runners.resolve(Some(&run.runner)) {
                Ok(r) => r,
                Err(err) => {
                    tracing::warn!("monitoring run {run_id}: {err:#}");
                    continue;
                }
            };
            let mut handle = RunHandle::new(&run.runner, &native_id);
            if let Some(wd) = &run.worktree_path {
                handle = handle.with_workdir(wd);
            }
            if let Some(aid) = &run.agent_id {
                handle = handle.with_agent_id(aid.clone());
            }
            probe_jobs.push((run_id.clone(), run.clone(), runner, handle));
        }

        let client = self.client().clone();
        let device = self.ctx.device.clone();
        let thread_check = self.timing.thread_check;
        let mut renew_stream = futures_util::stream::iter(probe_jobs)
            .map(move |(run_id, run, runner, handle)| {
                let client = client.clone();
                let device = device.clone();
                async move {
                    let status =
                        match tokio::time::timeout(thread_check, runner.status(&handle)).await {
                            Ok(Ok(status)) => status,
                            Ok(Err(err)) => {
                                tracing::warn!("checking status of managed run {run_id}: {err:#}");
                                return RenewOutcome::Skipped;
                            }
                            Err(_) => {
                                tracing::warn!(
                                    "checking status of managed run {run_id} timed out after {}s",
                                    thread_check.as_secs()
                                );
                                return RenewOutcome::Skipped;
                            }
                        };

                    let (keep_live, next_server_state, paused_cancel_reason) = match status.state {
                        RunnerState::Starting | RunnerState::Running if status.runnable => {
                            let state_update = if run.waiting_external {
                                Some(RunState::Running)
                            } else {
                                None
                            };
                            (true, state_update, None)
                        }
                        RunnerState::WaitingExternal if status.runnable => {
                            if run.kind == RunKind::Worker
                                && let Some(tid) = run.task_id.as_ref()
                                && let Some(aid) = run.agent_id.as_ref()
                                && let WorkerBlockedWait::PausedNoOpenAsk { reason } =
                                    worker_blocked_wait_with(
                                        &client, &device, &run_id, tid, aid, now,
                                    )
                                    .await
                            {
                                (false, None, Some(reason))
                            } else {
                                let state_update = if !run.waiting_external {
                                    Some(RunState::WaitingExternal)
                                } else {
                                    None
                                };
                                (true, state_update, None)
                            }
                        }
                        RunnerState::Idle if status.runnable => {
                            if status.busy {
                                let state_update = if run.waiting_external {
                                    Some(RunState::Running)
                                } else {
                                    None
                                };
                                (true, state_update, None)
                            } else if run.kind == RunKind::Worker
                                && let Some(tid) = run.task_id.as_ref()
                                && let Some(aid) = run.agent_id.as_ref()
                            {
                                match worker_blocked_wait_with(
                                    &client, &device, &run_id, tid, aid, now,
                                )
                                .await
                                {
                                    WorkerBlockedWait::Waiting => {
                                        let state_update = if !run.waiting_external {
                                            Some(RunState::WaitingExternal)
                                        } else {
                                            None
                                        };
                                        (true, state_update, None)
                                    }
                                    WorkerBlockedWait::PausedNoOpenAsk { reason } => {
                                        (false, None, Some(reason))
                                    }
                                    WorkerBlockedWait::NotBlocked => {
                                        if status.runs.unwrap_or(0) == 0
                                            && now - run.started_at < RUN_START_GRACE
                                        {
                                            (true, None, None)
                                        } else {
                                            (false, None, None)
                                        }
                                    }
                                }
                            } else if status.runs.unwrap_or(0) == 0
                                && now - run.started_at < RUN_START_GRACE
                            {
                                (true, None, None)
                            } else {
                                (false, None, None)
                            }
                        }
                        _ => (false, None, None),
                    };

                    if keep_live {
                        match client
                            .update_run(
                                &run_id,
                                &UpdateRun {
                                    state: next_server_state,
                                    lease_ttl_secs: Some(RUN_LEASE_TTL_SECS_DEFAULT),
                                    ..UpdateRun::default()
                                },
                            )
                            .await
                        {
                            Ok(updated) => RenewOutcome::Renewed { run_id, updated },
                            Err(err)
                                if matches!(
                                    error_code(&err),
                                    Some(ErrorCode::InvalidTransition | ErrorCode::NotFound)
                                ) =>
                            {
                                RenewOutcome::ServerTerminal {
                                    run_id,
                                    run,
                                    runner,
                                    handle,
                                    workdir: status.workdir,
                                    err,
                                }
                            }
                            Err(err) => RenewOutcome::RenewError { run_id, err },
                        }
                    } else {
                        RenewOutcome::Ended {
                            run_id,
                            run,
                            runner,
                            handle,
                            status,
                            paused_cancel_reason,
                        }
                    }
                }
            })
            .buffer_unordered(RENEW_RUNS_CONCURRENCY);

        let mut to_finalize = Vec::new();
        while let Some(outcome) = renew_stream.next().await {
            match outcome {
                RenewOutcome::Skipped => {}
                RenewOutcome::Renewed { run_id, updated } => {
                    if let Some(entry) = self.state.managed_runs.get_mut(&run_id) {
                        entry.waiting_external = updated.state == RunState::WaitingExternal;
                        entry.last_renewed_at = Some(now);
                        entry.lease_expires_at = updated.lease_expires_at;
                    }
                    let _ = self.db.update_local_run_lease(
                        run_id.as_str(),
                        updated.lease_expires_at,
                        now,
                    );
                }
                RenewOutcome::RenewError { run_id, err } => {
                    tracing::warn!("renewing lease for managed run {run_id}: {err:#}");
                }
                terminal @ (RenewOutcome::ServerTerminal { .. } | RenewOutcome::Ended { .. }) => {
                    to_finalize.push(terminal);
                }
            }
        }
        drop(renew_stream);

        for outcome in to_finalize {
            match outcome {
                RenewOutcome::ServerTerminal {
                    run_id,
                    run,
                    runner,
                    handle,
                    workdir,
                    err,
                } => {
                    tracing::info!(
                        "managed run {run_id} is already terminal on server ({err:#}); cleaning up locally"
                    );
                    self.record_drop(
                        "managed_run_server_terminal",
                        Some(&run.board),
                        run.task_id.as_ref(),
                        run.agent_id.as_ref(),
                        &format!("server already closed run {run_id}: {err:#}"),
                        serde_json::to_value(&run).unwrap_or_default(),
                        now,
                    );
                    if error_code(&err) == Some(ErrorCode::InvalidTransition) {
                        let collected = match runner
                            .collect_token_usage(&handle)
                            .await
                            .filter(RunTokenUsage::is_non_zero)
                        {
                            Some(u) => Some(u),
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
                        if let Some(usage) = collected {
                            self.patch_missing_run_tokens(&run_id, None, usage).await;
                        }
                    }
                    runner.close(&handle).await;
                    let _ = self.db.update_local_run_runtime(
                        run_id.as_str(),
                        LocalRunState::Cancelled,
                        None,
                        None,
                        None,
                        true,
                        now,
                    );
                    let _ = self.db.remove_resource(&format!("run:{run_id}"));
                    self.state.managed_runs.remove(&run_id);
                    if run.kind == RunKind::Review {
                        self.self_restart_needed = true;
                    }
                    let _ = self.enqueue_transcript_archive(&run_id, Some(run.board.clone()), now);
                    self.finalize_ended_managed_run_worktree(
                        &run,
                        workdir.as_deref(),
                        Some(RunState::Cancelled),
                        now,
                    )
                    .await;
                }
                RenewOutcome::Ended {
                    run_id,
                    run,
                    runner,
                    handle,
                    status,
                    paused_cancel_reason,
                } => {
                    // Flush any trailing live events before closing the run.
                    let _ = self.flush_run_events_for(&run_id, now).await;
                    let runner_reason = status
                        .reason
                        .as_deref()
                        .map(str::trim)
                        .filter(|r| !r.is_empty())
                        .map(clip_run_reason)
                        .filter(|r| !r.trim().is_empty());
                    let is_paused_cancel = paused_cancel_reason.is_some();
                    let (desired_server_state, local_state, reason) = if let Some(pause_reason) =
                        paused_cancel_reason
                    {
                        (
                            RunState::Cancelled,
                            LocalRunState::Cancelled,
                            Some(clip_run_reason(&pause_reason)),
                        )
                    } else {
                        match status.state {
                            RunnerState::Succeeded => {
                                (RunState::Succeeded, LocalRunState::Finished, None)
                            }
                            RunnerState::Failed => (
                                RunState::Failed,
                                LocalRunState::Failed,
                                runner_reason
                                    .or_else(|| Some("runner reported failed state".to_owned())),
                            ),
                            RunnerState::Cancelled => (
                                RunState::Cancelled,
                                LocalRunState::Cancelled,
                                runner_reason
                                    .or_else(|| Some("runner reported cancelled state".to_owned())),
                            ),
                            RunnerState::Gone
                            | RunnerState::Starting
                            | RunnerState::Running
                            | RunnerState::WaitingExternal
                            | RunnerState::Idle
                            | RunnerState::Unknown => {
                                if status.runs.unwrap_or(0) > 0 {
                                    (RunState::Succeeded, LocalRunState::Finished, None)
                                } else if run.runner == "acp" {
                                    (
                                            RunState::Orphaned,
                                            LocalRunState::Orphaned,
                                            runner_reason.or_else(|| {
                                                Some(format!(
                                                    "ACP run {run_id} interrupted before turn completed (runner state={:?}, runs={:?})",
                                                    status.state, status.runs
                                                ))
                                            }),
                                        )
                                } else {
                                    (
                                        RunState::Failed,
                                        LocalRunState::Failed,
                                        runner_reason.or_else(|| {
                                            Some("runner session ended before running".to_owned())
                                        }),
                                    )
                                }
                            }
                        }
                    };
                    let expected_from = if run.waiting_external {
                        RunState::WaitingExternal
                    } else {
                        RunState::Running
                    };
                    let server_state = choose_valid_terminal(expected_from, desired_server_state)
                        .unwrap_or(desired_server_state);
                    let collected_usage = match runner
                        .collect_token_usage(&handle)
                        .await
                        .filter(RunTokenUsage::is_non_zero)
                    {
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
                    let outcome_val = collected_usage.map(|usage| usage.to_outcome_json());
                    if is_paused_cancel {
                        // Trail Rule: record cancellation before closing the idle runner or
                        // releasing device capacity.
                        self.record_drop(
                            "managed_run_paused_task_cancelled",
                            Some(&run.board),
                            run.task_id.as_ref(),
                            run.agent_id.as_ref(),
                            reason
                                .as_deref()
                                .unwrap_or("task blocked with auto=false and no open ask"),
                            serde_json::json!({
                                "run_id": run_id,
                                "kind": run.kind,
                                "runner": run.runner,
                                "native_id": run.native_id,
                                "runner_state": status.state,
                                "runs": status.runs,
                                "target_state": server_state,
                                "outcome": outcome_val,
                            }),
                            now,
                        );
                    } else if server_state == RunState::Orphaned {
                        // Trail Rule: record interruption before closing the runner or mutating state.
                        self.record_drop(
                            "managed_run_interrupted",
                            Some(&run.board),
                            run.task_id.as_ref(),
                            run.agent_id.as_ref(),
                            reason
                                .as_deref()
                                .unwrap_or("interrupted managed run finalized as orphaned"),
                            serde_json::json!({
                                "run_id": run_id,
                                "kind": run.kind,
                                "runner": run.runner,
                                "native_id": run.native_id,
                                "runner_state": status.state,
                                "runs": status.runs,
                                "target_state": server_state,
                                "outcome": outcome_val,
                            }),
                            now,
                        );
                    }
                    runner.close(&handle).await;
                    let mut settled = true;
                    let mut final_server_state: Option<RunState> = None;
                    match self
                        .patch_run_terminal(
                            &run_id,
                            expected_from,
                            desired_server_state,
                            reason.clone(),
                            collected_usage,
                        )
                        .await
                    {
                        Ok(state) => {
                            final_server_state = Some(state);
                        }
                        Err(err) => {
                            settled = false;
                            tracing::warn!(
                                "updating ended managed run {run_id} to {server_state:?}: {err:#}; keeping local_runs row active for retry"
                            );
                            self.defer_local_run_terminal_sync(
                                &run_id,
                                &PendingTerminalSync {
                                    server_state,
                                    local_state,
                                    reason,
                                    outcome: outcome_val,
                                },
                                true,
                                Some(local_run_from_managed(&run, now)),
                                now,
                            );
                        }
                    }
                    if final_server_state == Some(RunState::Succeeded) {
                        self.llm_spawn_backoffs.clear_runner(&run.runner);
                        self.clear_runner_auth_backoff(&run.runner);
                    }
                    if settled {
                        let _ = self.db.update_local_run_runtime(
                            run_id.as_str(),
                            local_state,
                            None,
                            None,
                            None,
                            true,
                            now,
                        );
                    }
                    let _ = self.db.remove_resource(&format!("run:{run_id}"));
                    self.state.managed_runs.remove(&run_id);
                    if run.kind == RunKind::Review {
                        self.self_restart_needed = true;
                    }
                    let _ = self.enqueue_transcript_archive(&run_id, Some(run.board.clone()), now);
                    self.finalize_ended_managed_run_worktree(
                        &run,
                        status.workdir.as_deref(),
                        final_server_state.or(Some(server_state)),
                        now,
                    )
                    .await;
                }
                _ => {}
            }
        }
        self.check_external_drain(now).await;
        self.maybe_trigger_self_restart(now).await;
        self.sync_resource_ledger(now);
        self.cleanup_ended_worktrees(now).await;
        if let Ok(vault) = crate::secret::SecretVault::from_env() {
            let purged = vault.sweep_expired(now);
            if purged > 0 {
                tracing::debug!("zeroized and unlinked {purged} expired local secret file(s)");
            }
        }
        self.notify_archive_worker();
        self.maybe_prune_local_state(now);
        let _ = self.save_at(now);
        Ok(())
    }

    /// Periodically prunes expired terminal `local_runs` rows in `daemon.db` and old local
    /// `$BOARD_HOME/state/transcripts/*.jsonl` files so long-running daemons stay bounded.
    pub(super) fn maybe_prune_local_state(&mut self, now: Timestamp) {
        if self
            .last_local_prune
            .is_some_and(|last| now - last < LOCAL_PRUNE_INTERVAL)
        {
            return;
        }
        self.last_local_prune = Some(now);
        match self
            .db
            .prune_local_runs(crate::local_db::LOCAL_RUNS_RETENTION_DAYS, now)
        {
            Ok(n) if n > 0 => tracing::debug!("pruned {n} expired local_runs row(s)"),
            Ok(_) => {}
            Err(err) => tracing::warn!("pruning expired local_runs rows: {err:#}"),
        }
        let pruned_transcripts = self.prune_local_transcripts(now);
        if pruned_transcripts > 0 {
            tracing::debug!("pruned {pruned_transcripts} expired local transcript file(s)");
        }
    }

    /// Removes expired local `$BOARD_HOME/state/transcripts/*.jsonl` files while preserving
    /// any file belonging to an active run or a pending `transcript_archive` outbox job.
    pub fn prune_local_transcripts(&mut self, now: Timestamp) -> usize {
        let dir = self.ctx.home.state_dir().join("transcripts");
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return 0;
        };
        let mut protected: BTreeSet<String> = self
            .state
            .managed_runs
            .keys()
            .chain(self.bg_merges.keys())
            .map(|id| id.as_str().to_owned())
            .collect();
        if let Ok(active) = self.db.list_active_local_runs() {
            for rec in active {
                protected.insert(rec.run_id);
            }
        }
        if let Ok(pending) = self
            .db
            .list_telemetry_by_kind(TELEMETRY_KIND_TRANSCRIPT_ARCHIVE)
        {
            for item in pending {
                if let Ok(job) = serde_json::from_str::<TranscriptArchiveJob>(&item.payload_json) {
                    protected.insert(job.run_id.as_str().to_owned());
                }
            }
        }

        let mut existing_stems = BTreeSet::new();
        let mut removed = 0usize;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("jsonl") || !path.is_file() {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            existing_stems.insert(stem.to_owned());
            if protected.contains(stem) {
                continue;
            }
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            let Ok(modified) = meta.modified() else {
                continue;
            };
            let mtime: Timestamp = chrono::DateTime::<chrono::Utc>::from(modified);
            let is_archived = self
                .archived_transcripts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains(stem);
            let max_age = if is_archived {
                ARCHIVED_TRANSCRIPT_LOCAL_GRACE
            } else {
                UNARCHIVED_TRANSCRIPT_LOCAL_RETENTION
            };
            if now - mtime >= max_age && std::fs::remove_file(&path).is_ok() {
                self.archived_transcripts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(stem);
                existing_stems.remove(stem);
                removed += 1;
            }
        }
        // Drop exhausted-archive markers once their local transcript file is gone so the
        // persisted KV set stays bounded over long daemon lifetimes.
        let exhausted_changed = {
            let mut exhausted = self
                .exhausted_transcripts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let before = exhausted.len();
            exhausted.retain(|stem| existing_stems.contains(stem));
            exhausted.len() != before
        };
        if exhausted_changed {
            let snapshot = self
                .exhausted_transcripts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let _ = self
                .db
                .save_kv_json(KV_EXHAUSTED_TRANSCRIPT_ARCHIVES, &snapshot, now);
        }
        removed
    }

    /// Reconciles non-terminal rows in `daemon.db`'s `local_runs` table (`intent`, `starting`,
    /// `running`) that are not actively tracked in memory (`managed_runs`, `bg_merges`,
    /// `workers`, `judges`) against the server's run state and local handles.
    ///
    /// Runs on startup and each reconcile pass so rows left behind by daemon restarts, crash
    /// windows between write-before-act intent persistence and spawn, or server-side orphaning
    /// are cleanly marked terminal (`finished` / `failed` / `cancelled` / `orphaned`) with a
    /// Trail Rule drop record and never linger as ghost rows in `daemon.db`.
    pub async fn reconcile_stale_local_runs(&mut self, now: Timestamp) -> usize {
        let active_rows = match self.db.list_active_local_runs() {
            Ok(rows) => rows,
            Err(err) => {
                tracing::warn!("listing active local_runs for reconciliation: {err:#}");
                return 0;
            }
        };
        let mut remaining_active_local_ids: BTreeSet<String> =
            active_rows.iter().map(|r| r.run_id.clone()).collect();
        let mut reconciled = 0usize;
        for rec in active_rows {
            let parsed_run_id = rec.run_id.parse::<RunId>().ok();
            let tracked_in_memory = parsed_run_id.as_ref().is_some_and(|rid| {
                self.state.managed_runs.contains_key(rid) || self.bg_merges.contains_key(rid)
            }) || self.state.workers.values().any(|w| {
                w.run_id.as_deref() == Some(rec.run_id.as_str())
                    || (rec.session_id.is_some() && w.thread == rec.session_id)
            }) || self.state.judges.iter().any(|j| {
                j.run_id.as_deref() == Some(rec.run_id.as_str())
                    || (rec.session_id.is_some() && j.thread == rec.session_id)
            });
            if tracked_in_memory {
                continue;
            }

            // Fast path: a previous terminal PATCH (`fail_claimed_run`, `cancel_stale_claimed_worker`,
            // `renew_runs`, `finalize_in_flight_acp_runs_on_stop`, etc.) failed with a transient
            // error (e.g. 502) or was interrupted by `SIGKILL` after write-ahead persistence, and
            // recorded its exact intended transition in `pending_terminal_sync`. Retry now.
            if let Some(pending) = parse_pending_terminal_sync(rec.meta_json.as_deref()) {
                if rec.runner == "acp" && rec.pid.is_some() {
                    let guard_ctx = crate::process_identity::ProcessGuardContext {
                        home: &self.ctx.home,
                        now,
                        run_id: &rec.run_id,
                        action: "reconcile_pending_terminal_sync",
                    };
                    let _ = crate::acp_runner::terminate_detached_process_group(
                        rec.pid,
                        rec.process_identity.as_ref(),
                        Duration::from_secs(2),
                        &guard_ctx,
                    )
                    .await;
                }
                let settled = if let Some(ref run_id) = parsed_run_id {
                    self.retry_pending_terminal_sync(run_id, &pending).await
                } else {
                    true
                };
                if !settled {
                    continue;
                }
                if let Err(err) = self.db.update_local_run_runtime(
                    &rec.run_id,
                    pending.local_state,
                    None,
                    None,
                    None,
                    true,
                    now,
                ) {
                    tracing::warn!(
                        "marking retried local_runs row {} as {:?}: {err:#}",
                        rec.run_id,
                        pending.local_state
                    );
                    continue;
                }
                let _ = self.db.remove_resource(&format!("run:{}", rec.run_id));
                remaining_active_local_ids.remove(&rec.run_id);
                tracing::info!(
                    "finished pending terminal PATCH for local_runs row {} ({} / {}) -> server {:?} / local {:?}",
                    rec.run_id,
                    rec.kind,
                    rec.runner,
                    pending.server_state,
                    pending.local_state
                );
                reconciled += 1;
                continue;
            }

            let acp_guard_ctx = crate::process_identity::ProcessGuardContext {
                home: &self.ctx.home,
                now,
                run_id: &rec.run_id,
                action: "reconcile_stale_local_runs",
            };
            let acp_verification = if rec.runner == "acp" {
                Some(crate::acp_runner::verify_persisted_process_group(
                    rec.pid,
                    rec.process_identity.as_ref(),
                    &acp_guard_ctx,
                ))
            } else {
                None
            };
            let acp_alive = matches!(
                acp_verification,
                Some(crate::process_identity::ProcessVerification::Verified(_))
            );
            let acp_mismatch_note = match acp_verification {
                Some(crate::process_identity::ProcessVerification::Mismatch(ref m)) => {
                    Some(format!(
                        "; process identity mismatch ({}, trail: state/acp-process-mismatches.jsonl): {}",
                        m.reason.as_str(),
                        m.detail
                    ))
                }
                _ => None,
            };

            let mut server_run_for_tokens: Option<board_proto::Run> = None;
            let decision: Option<(Option<RunState>, LocalRunState, String, bool)> = if let Some(
                ref run_id,
            ) =
                parsed_run_id
            {
                match self.client().get_run(run_id).await {
                    Ok(server_run) if server_run.state.is_terminal() => {
                        let local_state = match server_run.state {
                            RunState::Succeeded => LocalRunState::Finished,
                            RunState::Cancelled | RunState::Preempted => LocalRunState::Cancelled,
                            RunState::Orphaned => LocalRunState::Orphaned,
                            _ => LocalRunState::Failed,
                        };
                        let teardown_acp = rec.runner == "acp" && acp_alive;
                        let srv_state = server_run.state;
                        server_run_for_tokens = Some(server_run);
                        let mismatch_suffix = acp_mismatch_note.as_deref().unwrap_or("");
                        Some((
                            None,
                            local_state,
                            format!(
                                "server run {run_id} is already terminal ({srv_state:?}); reconciling stale local_runs row (was {:?}){mismatch_suffix}",
                                rec.state
                            ),
                            teardown_acp,
                        ))
                    }
                    Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                        if rec.runner == "acp" && acp_alive {
                            None
                        } else {
                            let mismatch_suffix = acp_mismatch_note.as_deref().unwrap_or("");
                            Some((
                                None,
                                LocalRunState::Orphaned,
                                format!(
                                    "server run {run_id} not found (404); reconciling stale local_runs row (was {:?}){mismatch_suffix}",
                                    rec.state
                                ),
                                false,
                            ))
                        }
                    }
                    Ok(server_run) => {
                        let srv_state = server_run.state;
                        let srv_agent_id = server_run.agent_id.clone();
                        server_run_for_tokens = Some(server_run);
                        // Server still considers the run live; check if its local handle is
                        // definitively gone (deterministic run not in bg_merges, pre-spawn
                        // intent without session_id, dead ACP pid, or ended T3 thread).
                        if rec.runner == DETERMINISTIC_RUNNER_KIND {
                            if srv_state == RunState::WaitingExternal {
                                // A parked `waiting_external` deterministic merge run has no
                                // local in-process handle by design; reconcile only the stale
                                // `local_runs` row without failing the server run.
                                Some((
                                    None,
                                    LocalRunState::Finished,
                                    format!(
                                        "deterministic run {run_id} is parked in waiting_external on server; clearing stale local_runs row (was {:?})",
                                        rec.state
                                    ),
                                    false,
                                ))
                            } else {
                                Some((
                                    choose_valid_terminal(srv_state, RunState::Failed),
                                    LocalRunState::Orphaned,
                                    format!(
                                        "deterministic run {run_id} has no live in-process handle across restart (server {srv_state:?}, local {:?})",
                                        rec.state
                                    ),
                                    false,
                                ))
                            }
                        } else if rec.state == LocalRunState::Intent || rec.session_id.is_none() {
                            // An `acp` run that never obtained a session handle and is still
                            // pre-running on the server (`Leased` or `Starting`) was interrupted
                            // before any agent turn began (e.g. `reconcile_budget` timeout during
                            // worktree/fetch/spawn prep, or daemon restart mid-claim). Cancel it
                            // (matching Pass 2's `Leased => Cancelled`) rather than reporting
                            // `Orphaned`, which would falsely inflate device orphan-storm signals
                            // when no live session was lost (`agent-board-1210`).
                            let (desired, local_state) = if rec.runner == "acp"
                                && matches!(srv_state, RunState::Leased | RunState::Starting)
                            {
                                (RunState::Cancelled, LocalRunState::Cancelled)
                            } else if rec.runner == "acp" {
                                (RunState::Orphaned, LocalRunState::Orphaned)
                            } else {
                                (RunState::Failed, LocalRunState::Orphaned)
                            };
                            Some((
                                choose_valid_terminal(srv_state, desired),
                                local_state,
                                format!(
                                    "untracked {} run {run_id} stuck in {:?} without session handle (server {srv_state:?}; likely reconcile_budget timeout or restart)",
                                    rec.runner, rec.state
                                ),
                                false,
                            ))
                        } else if rec.runner == "acp" {
                            if acp_alive {
                                if srv_state == RunState::WaitingExternal
                                    && rec.kind == "worker"
                                    && let Some(tid) = rec.task_id.as_ref()
                                    && let Some(aid) = srv_agent_id.as_ref()
                                    && let WorkerBlockedWait::PausedNoOpenAsk { reason } =
                                        self.worker_blocked_wait(run_id, tid, aid, now).await
                                {
                                    Some((
                                        choose_valid_terminal(srv_state, RunState::Cancelled),
                                        LocalRunState::Cancelled,
                                        format!(
                                            "untracked waiting_external ACP worker {run_id}: {reason}"
                                        ),
                                        true,
                                    ))
                                } else {
                                    None
                                }
                            } else {
                                let mismatch_suffix = acp_mismatch_note.as_deref().unwrap_or("");
                                Some((
                                    choose_valid_terminal(srv_state, RunState::Orphaned),
                                    LocalRunState::Orphaned,
                                    format!(
                                        "untracked ACP run {run_id} process {:?} is no longer alive (server {srv_state:?}){mismatch_suffix}",
                                        rec.pid
                                    ),
                                    false,
                                ))
                            }
                        } else if let Some(session_id) = rec.session_id.as_deref()
                            && let Ok(runner) = self.runners.resolve(Some(&rec.runner))
                        {
                            let mut handle = RunHandle::new(&rec.runner, session_id);
                            if let Some(wd) = &rec.worktree_path {
                                handle = handle.with_workdir(wd);
                            }
                            match tokio::time::timeout(
                                self.timing.thread_check,
                                runner.status(&handle),
                            )
                            .await
                            {
                                Ok(Ok(status)) => {
                                    let wait = if rec.kind == "worker"
                                        && !status.busy
                                        && let Some(tid) = rec.task_id.as_ref()
                                        && let Some(aid) = srv_agent_id.as_ref()
                                    {
                                        Some(self.worker_blocked_wait(run_id, tid, aid, now).await)
                                    } else {
                                        None
                                    };
                                    if let Some(WorkerBlockedWait::PausedNoOpenAsk { reason }) =
                                        wait
                                    {
                                        Some((
                                            choose_valid_terminal(srv_state, RunState::Cancelled),
                                            LocalRunState::Cancelled,
                                            format!(
                                                "untracked {} worker {run_id} ({session_id}): {reason}",
                                                rec.runner
                                            ),
                                            false,
                                        ))
                                    } else {
                                        let blocked_worker =
                                            matches!(wait, Some(WorkerBlockedWait::Waiting))
                                                || (wait.is_none()
                                                    && srv_state == RunState::WaitingExternal);
                                        let ended = !status.runnable
                                            || (!status.busy
                                                && status.runs.unwrap_or(0) > 0
                                                && !blocked_worker);
                                        if ended {
                                            let (desired_srv, loc) = match status.state {
                                                RunnerState::Cancelled => {
                                                    (RunState::Cancelled, LocalRunState::Cancelled)
                                                }
                                                RunnerState::Failed => {
                                                    (RunState::Failed, LocalRunState::Failed)
                                                }
                                                _ if status.runs.unwrap_or(0) > 0 => {
                                                    (RunState::Succeeded, LocalRunState::Finished)
                                                }
                                                _ => (RunState::Failed, LocalRunState::Orphaned),
                                            };
                                            let reason_suffix = status
                                                .reason
                                                .as_deref()
                                                .map(str::trim)
                                                .filter(|r| !r.is_empty())
                                                .map(|r| format!(": {r}"))
                                                .unwrap_or_default();
                                            Some((
                                                choose_valid_terminal(srv_state, desired_srv),
                                                loc,
                                                format!(
                                                    "untracked {} session {session_id} for {run_id} ended (runner state={:?}, runs={:?}){reason_suffix}",
                                                    rec.runner, status.state, status.runs
                                                ),
                                                false,
                                            ))
                                        } else {
                                            None
                                        }
                                    }
                                }
                                _ => None,
                            }
                        } else {
                            None
                        }
                    }
                    Err(err) => {
                        tracing::debug!(
                            "checking stale local_runs row {} against server: {err:#}",
                            rec.run_id
                        );
                        None
                    }
                }
            } else if rec.runner == DETERMINISTIC_RUNNER_KIND
                || rec.state == LocalRunState::Intent
                || rec.session_id.is_none()
                || (rec.runner == "acp" && !acp_alive)
            {
                let mismatch_suffix = acp_mismatch_note.as_deref().unwrap_or("");
                Some((
                    None,
                    LocalRunState::Orphaned,
                    format!(
                        "untracked local-only {} run {} has no active handle (was {:?}){mismatch_suffix}",
                        rec.runner, rec.run_id, rec.state
                    ),
                    false,
                ))
            } else if let Some(session_id) = rec.session_id.as_deref()
                && let Ok(runner) = self.runners.resolve(Some(&rec.runner))
            {
                let mut handle = RunHandle::new(&rec.runner, session_id);
                if let Some(wd) = &rec.worktree_path {
                    handle = handle.with_workdir(wd);
                }
                match tokio::time::timeout(self.timing.thread_check, runner.status(&handle)).await {
                    Ok(Ok(status))
                        if !status.runnable || (!status.busy && status.runs.unwrap_or(0) > 0) =>
                    {
                        let loc = if status.runs.unwrap_or(0) > 0
                            && !matches!(status.state, RunnerState::Failed | RunnerState::Cancelled)
                        {
                            LocalRunState::Finished
                        } else if status.state == RunnerState::Cancelled {
                            LocalRunState::Cancelled
                        } else {
                            LocalRunState::Orphaned
                        };
                        let reason_suffix = status
                            .reason
                            .as_deref()
                            .map(str::trim)
                            .filter(|r| !r.is_empty())
                            .map(|r| format!(": {r}"))
                            .unwrap_or_default();
                        Some((
                            None,
                            loc,
                            format!(
                                "untracked local {} session {session_id} ({}) ended (runner state={:?}){reason_suffix}",
                                rec.runner, rec.run_id, status.state
                            ),
                            false,
                        ))
                    }
                    _ => None,
                }
            } else {
                None
            };

            let Some((server_target, local_state, cause, teardown_acp)) = decision else {
                continue;
            };
            // Trail Rule: record reconciliation before mutating local_runs or server state.
            self.record_drop(
                "reconcile_stale_local_run",
                Some(&rec.board),
                rec.task_id.as_ref(),
                None,
                &cause,
                serde_json::to_value(&rec).unwrap_or_default(),
                now,
            );
            if teardown_acp {
                let _ = crate::acp_runner::terminate_detached_process_group(
                    rec.pid,
                    rec.process_identity.as_ref(),
                    Duration::from_secs(2),
                    &acp_guard_ctx,
                )
                .await;
            }
            let backfill_tokens = if let Some(ref run_id) = parsed_run_id
                && rec.runner != DETERMINISTIC_RUNNER_KIND
                && !outcome_has_tokens(
                    server_run_for_tokens
                        .as_ref()
                        .and_then(|r| r.outcome.as_ref()),
                ) {
                let runner_tokens = if let Some(session_id) = rec.session_id.as_deref()
                    && let Ok(runner) = self.runners.resolve(Some(&rec.runner))
                {
                    let mut handle = RunHandle::new(&rec.runner, session_id);
                    if let Some(wd) = &rec.worktree_path {
                        handle = handle.with_workdir(wd);
                    }
                    runner
                        .collect_token_usage(&handle)
                        .await
                        .filter(RunTokenUsage::is_non_zero)
                } else {
                    None
                };
                match runner_tokens {
                    Some(u) => Some(u),
                    None => {
                        self.collect_local_run_tokens(
                            run_id,
                            &rec.runner,
                            rec.session_id.as_deref(),
                            server_run_for_tokens
                                .as_ref()
                                .and_then(|r| r.agent_id.as_ref()),
                            server_run_for_tokens
                                .as_ref()
                                .and_then(|r| r.started_at.or(Some(r.created_at))),
                            server_run_for_tokens.as_ref().and_then(|r| r.ended_at),
                        )
                        .await
                    }
                }
            } else {
                None
            };
            if let (Some(run_id), Some(srv_state)) = (parsed_run_id.as_ref(), server_target) {
                let outcome = backfill_tokens.map(|usage| {
                    Some(
                        usage.merge_into_outcome_json(
                            server_run_for_tokens
                                .as_ref()
                                .and_then(|r| r.outcome.as_ref()),
                        ),
                    )
                });
                if let Err(err) = self
                    .client()
                    .update_run(
                        run_id,
                        &UpdateRun {
                            state: Some(srv_state),
                            reason: Some(clip_run_reason(&cause)),
                            outcome,
                            ..UpdateRun::default()
                        },
                    )
                    .await
                {
                    if error_code(&err) == Some(ErrorCode::InvalidTransition) {
                        if let Some(usage) = backfill_tokens {
                            self.patch_missing_run_tokens(run_id, None, usage).await;
                        }
                    } else if error_code(&err) != Some(ErrorCode::NotFound) {
                        tracing::warn!(
                            "updating stale server run {run_id} to {srv_state:?} during local_runs reconcile: {err:#}; will retry on next reconcile"
                        );
                        continue;
                    }
                }
            } else if let (Some(run_id), Some(usage)) = (parsed_run_id.as_ref(), backfill_tokens) {
                self.patch_missing_run_tokens(
                    run_id,
                    server_run_for_tokens.as_ref().map(|r| r.outcome.as_ref()),
                    usage,
                )
                .await;
            }
            if let Err(err) = self.db.update_local_run_runtime(
                &rec.run_id,
                local_state,
                None,
                None,
                None,
                true,
                now,
            ) {
                tracing::warn!(
                    "marking stale local_runs row {} as {:?}: {err:#}",
                    rec.run_id,
                    local_state
                );
                continue;
            }
            let _ = self.db.remove_resource(&format!("run:{}", rec.run_id));
            remaining_active_local_ids.remove(&rec.run_id);
            tracing::info!(
                "reconciled stale local_runs row {} ({} / {}) -> {:?}: {cause}",
                rec.run_id,
                rec.kind,
                rec.runner,
                local_state
            );
            reconciled += 1;
        }

        // Pass 2: in pull mode, query active managed runs on the server owned by this device so
        // runs that never wrote an active `local_runs` row (e.g. a `POST /v1/dispatch/claim`
        // cancelled by `reconcile_budget` mid-response, or an already-terminal local row whose
        // server PATCH was lost) are transitioned to terminal immediately with a Trail Rule drop
        // record instead of lingering until the 3-minute orphan sweeper (`agent-board-822`).
        if !self.is_pull_mode() {
            if reconciled > 0 {
                self.cleanup_ended_worktrees(now).await;
            }
            return reconciled;
        }
        let server_active_runs = match self
            .client()
            .list_runs(&board_proto::RunFilter {
                device: Some(self.ctx.device.clone()),
                origin: Some(board_proto::RunOrigin::Managed),
                active: Some(true),
                limit: Some(board_proto::RUNS_LIMIT_MAX),
                ..board_proto::RunFilter::default()
            })
            .await
        {
            Ok(runs) => runs,
            Err(err) => {
                tracing::debug!(
                    "listing server-active managed runs for {} during reconciliation: {err:#}",
                    self.ctx.device
                );
                if reconciled > 0 {
                    self.cleanup_ended_worktrees(now).await;
                }
                return reconciled;
            }
        };

        for srv_run in server_active_runs {
            if srv_run.device != self.ctx.device
                || srv_run.origin != board_proto::RunOrigin::Managed
                || srv_run.state.is_terminal()
                || srv_run.state == RunState::Queued
            {
                continue;
            }
            // Parked `waiting_external` deterministic merge runs have no local in-process
            // handle by design and are re-claimed in place after backoff.
            if srv_run.state == RunState::WaitingExternal
                && (srv_run.kind == RunKind::Merge || srv_run.runner == DETERMINISTIC_RUNNER_KIND)
            {
                continue;
            }
            let tracked_in_memory = self.state.managed_runs.contains_key(&srv_run.id)
                || self.bg_merges.contains_key(&srv_run.id)
                || self.state.workers.values().any(|w| {
                    w.run_id.as_deref() == Some(srv_run.id.as_str())
                        || (srv_run.agent_id.is_some() && w.agent_id == srv_run.agent_id)
                })
                || self.state.judges.iter().any(|j| {
                    j.run_id.as_deref() == Some(srv_run.id.as_str())
                        || (srv_run.agent_id.is_some() && j.agent_id == srv_run.agent_id)
                });
            if tracked_in_memory || remaining_active_local_ids.contains(srv_run.id.as_str()) {
                continue;
            }

            let local_rec = match self.db.get_local_run(srv_run.id.as_str()) {
                Ok(rec) => rec,
                Err(err) => {
                    tracing::warn!(
                        "reading local_runs row for server-active run {}: {err:#}",
                        srv_run.id
                    );
                    continue;
                }
            };
            if local_rec.as_ref().is_some_and(|r| !r.state.is_terminal()) {
                continue;
            }

            let desired_state = match local_rec.as_ref().map(|r| r.state) {
                Some(LocalRunState::Finished) => RunState::Succeeded,
                Some(LocalRunState::Cancelled) => RunState::Cancelled,
                Some(LocalRunState::Orphaned) => RunState::Orphaned,
                Some(LocalRunState::Failed) => RunState::Failed,
                None if srv_run.state == RunState::Leased => RunState::Cancelled,
                None if srv_run.runner == "acp" => RunState::Orphaned,
                _ => RunState::Failed,
            };
            let Some(target_state) = choose_valid_terminal(srv_run.state, desired_state) else {
                continue;
            };
            let cause = match local_rec.as_ref() {
                Some(rec) => format!(
                    "server-active managed {} run {} ({:?}) has already-terminal local_runs row ({:?}) and is not tracked in memory",
                    srv_run.runner, srv_run.id, srv_run.state, rec.state
                ),
                None => format!(
                    "server-active managed {} run {} ({:?}) on {} has no local_runs row and is not tracked in memory (likely dropped in-flight claim)",
                    srv_run.runner, srv_run.id, srv_run.state, self.ctx.device
                ),
            };
            let backfill_tokens = if srv_run.runner != DETERMINISTIC_RUNNER_KIND
                && !outcome_has_tokens(srv_run.outcome.as_ref())
            {
                self.collect_local_run_tokens(
                    &srv_run.id,
                    &srv_run.runner,
                    local_rec.as_ref().and_then(|r| r.session_id.as_deref()),
                    srv_run.agent_id.as_ref(),
                    srv_run.started_at.or(Some(srv_run.created_at)),
                    srv_run.ended_at,
                )
                .await
            } else {
                None
            };
            let outcome = backfill_tokens
                .map(|usage| Some(usage.merge_into_outcome_json(srv_run.outcome.as_ref())));

            // Trail Rule: record reconciliation before mutating server state.
            self.record_drop(
                "reconcile_untracked_server_run",
                srv_run.board.as_ref(),
                srv_run.task_id.as_ref(),
                srv_run.agent_id.as_ref(),
                &cause,
                serde_json::json!({
                    "run_id": srv_run.id,
                    "kind": srv_run.kind,
                    "runner": srv_run.runner,
                    "server_state": srv_run.state,
                    "target_state": target_state,
                    "local_state": local_rec.as_ref().map(|r| r.state),
                    "outcome": outcome.as_ref().and_then(|o| o.as_ref()),
                }),
                now,
            );

            match self
                .client()
                .update_run(
                    &srv_run.id,
                    &UpdateRun {
                        state: Some(target_state),
                        reason: Some(clip_run_reason(&cause)),
                        outcome,
                        ..UpdateRun::default()
                    },
                )
                .await
            {
                Ok(_) => {
                    let _ = self.db.remove_resource(&format!("run:{}", srv_run.id));
                    tracing::info!(
                        "reconciled untracked server-active run {} ({:?} / {}) -> {:?}: {cause}",
                        srv_run.id,
                        srv_run.kind,
                        srv_run.runner,
                        target_state
                    );
                    reconciled += 1;
                }
                Err(err) if is_terminal_patch_settled(&err) => {
                    if error_code(&err) == Some(ErrorCode::InvalidTransition)
                        && let Some(usage) = backfill_tokens
                    {
                        self.patch_missing_run_tokens(&srv_run.id, None, usage)
                            .await;
                    }
                    let _ = self.db.remove_resource(&format!("run:{}", srv_run.id));
                    reconciled += 1;
                }
                Err(err) => {
                    tracing::warn!(
                        "transitioning untracked server-active run {} to {:?}: {err:#}; will retry on next reconcile",
                        srv_run.id,
                        target_state
                    );
                }
            }
        }

        if reconciled > 0 {
            self.cleanup_ended_worktrees(now).await;
        }
        reconciled
    }

    pub(super) async fn retry_pending_terminal_sync(
        &self,
        run_id: &RunId,
        pending: &PendingTerminalSync,
    ) -> bool {
        let reason = pending.reason.as_deref().map(clip_run_reason);
        match self
            .client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(pending.server_state),
                    reason: reason.clone(),
                    outcome: pending.outcome.clone().map(Some),
                    ..UpdateRun::default()
                },
            )
            .await
        {
            Ok(_) => true,
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => true,
            Err(err) if error_code(&err) == Some(ErrorCode::InvalidTransition) => {
                match self.client().get_run(run_id).await {
                    Ok(server_run) if server_run.state.is_terminal() => {
                        if let Some(ref pending_outcome) = pending.outcome
                            && outcome_has_tokens(Some(pending_outcome))
                            && !outcome_has_tokens(server_run.outcome.as_ref())
                        {
                            let merged =
                                merge_outcome_json(server_run.outcome.as_ref(), pending_outcome);
                            let _ = self
                                .client()
                                .update_run(
                                    run_id,
                                    &UpdateRun {
                                        outcome: Some(Some(merged)),
                                        ..UpdateRun::default()
                                    },
                                )
                                .await;
                        }
                        true
                    }
                    Ok(server_run) => {
                        let Some(fallback_state) =
                            choose_valid_terminal(server_run.state, pending.server_state)
                        else {
                            return false;
                        };
                        match self
                            .client()
                            .update_run(
                                run_id,
                                &UpdateRun {
                                    state: Some(fallback_state),
                                    reason,
                                    outcome: pending.outcome.clone().map(Some),
                                    ..UpdateRun::default()
                                },
                            )
                            .await
                        {
                            Ok(_) => true,
                            Err(retry_err) if is_terminal_patch_settled(&retry_err) => true,
                            Err(retry_err) => {
                                tracing::warn!(
                                    "retrying fallback pending terminal PATCH for run {run_id} ({fallback_state:?}): {retry_err:#}; will retry on next reconcile"
                                );
                                false
                            }
                        }
                    }
                    Err(get_err) if error_code(&get_err) == Some(ErrorCode::NotFound) => true,
                    Err(get_err) => {
                        tracing::warn!(
                            "inspecting run {run_id} after InvalidTransition on pending terminal PATCH: {get_err:#}; will retry on next reconcile"
                        );
                        false
                    }
                }
            }
            Err(err) => {
                tracing::warn!(
                    "retrying pending terminal PATCH for run {run_id} ({:?}): {err:#}; will retry on next reconcile",
                    pending.server_state
                );
                false
            }
        }
    }

    /// Reconciles local interactive agents registered on this device across all locally
    /// reachable interactive host backends (both the configured primary `interactive_host` and
    /// any secondary installed hosts, such as local T3 alongside Orca or vice versa) so
    /// interrupted, settled, archived, deleted, or worktree-removed interactive sessions
    /// transition to `ended` or `idle` promptly instead of waiting `owner_left_secs` (1 hour)
    /// for server-side `end_unseen`.
    ///
    /// Covers:
    /// - Local interactive agents currently marked `running` on the server (excluding active
    ///   managed runs tracked by this daemon).
    /// - Local interactive agents currently marked `idle` that still own an active task
    ///   (`doing`/`review`/`blocked`), prioritized ahead of non-owner idle agents.
    /// - Remaining non-paused, non-managed local interactive agents currently marked `idle`
    ///   without an active task (e.g. finished workers whose tasks are `done`/`dropped` or
    ///   interactive sessions), rotated across passes within `LOCAL_INTERACTIVE_SYNC_LIMIT` and
    ///   `LOCAL_INTERACTIVE_SYNC_BUDGET` so live interactive sessions cannot starve older
    ///   finished sessions.
    pub async fn reconcile_local_interactive_agents(&mut self, now: Timestamp) -> usize {
        const LOCAL_INTERACTIVE_SYNC_BUDGET: Duration = Duration::from_secs(10);
        let deadline = tokio::time::Instant::now() + LOCAL_INTERACTIVE_SYNC_BUDGET;
        self.reconcile_local_interactive_agents_budgeted(now, deadline, true)
            .await
    }

    /// Fast-cadence local interactive sync for `running` local interactive agents only (a single
    /// `GET /v1/agents?state=running` probe when none are running), called on
    /// [`Timing::local_interactive_sync_every`] so interrupted or archived sessions flip to
    /// `idle`/`ended` within seconds across all locally reachable interactive hosts.
    pub async fn reconcile_local_interactive_running_agents(&mut self, now: Timestamp) -> usize {
        const FAST_SYNC_BUDGET: Duration = Duration::from_secs(5);
        let deadline = tokio::time::Instant::now() + FAST_SYNC_BUDGET;
        self.reconcile_local_interactive_agents_budgeted(now, deadline, false)
            .await
    }

    pub(super) async fn reconcile_local_interactive_agents_budgeted(
        &mut self,
        now: Timestamp,
        reconcile_deadline: tokio::time::Instant,
        include_idle_owners: bool,
    ) -> usize {
        const LOCAL_INTERACTIVE_IDLE_GRACE: TimeDelta = TimeDelta::seconds(5);
        const LOCAL_INTERACTIVE_SYNC_LIMIT: usize = 32;
        const LOCAL_INTERACTIVE_SYNC_BUDGET: Duration = Duration::from_secs(10);
        const LOCAL_INTERACTIVE_TOKEN_READ_TIMEOUT: Duration = Duration::from_secs(2);

        let hosts_by_source = self.reconcile_interactive_hosts_map();
        if hosts_by_source.is_empty() {
            return 0;
        }
        let primary_source = self.interactive_source();

        /// Whether any currently `running` agent on the board is delegated (directly or
        /// transitively up to 8 hops via `parent_agent` / legacy `t3_parent`) by `agent_id`.
        fn has_live_delegate(
            known: &[(AgentId, Option<AgentId>, bool)],
            agent_id: &AgentId,
        ) -> bool {
            let mut frontier: Vec<AgentId> = vec![agent_id.clone()];
            let mut visited: BTreeSet<AgentId> = BTreeSet::from([agent_id.clone()]);
            for _ in 0..8 {
                if frontier.is_empty() {
                    break;
                }
                let mut next = Vec::new();
                for (id, parent, is_running) in known {
                    let Some(parent) = parent else {
                        continue;
                    };
                    if !frontier.contains(parent) {
                        continue;
                    }
                    if *is_running {
                        return true;
                    }
                    if visited.insert(id.clone()) {
                        next.push(id.clone());
                    }
                }
                frontier = next;
            }
            false
        }
        let sync_deadline =
            (tokio::time::Instant::now() + LOCAL_INTERACTIVE_SYNC_BUDGET).min(reconcile_deadline);
        if tokio::time::Instant::now() >= sync_deadline {
            return 0;
        }

        let running_agents = match self
            .client()
            .agents_with_state(None, Some(AgentState::Running))
            .await
        {
            Ok(list) => list,
            Err(err) => {
                tracing::debug!("listing running agents for local interactive sync: {err:#}");
                return 0;
            }
        };

        let mut known_parent_links: Vec<(AgentId, Option<AgentId>, bool)> = running_agents
            .iter()
            .map(|a| (a.id.clone(), a.effective_parent_agent(), true))
            .collect();
        let mut candidates: Vec<(Agent, bool)> = running_agents
            .into_iter()
            .filter(|a| {
                a.device == self.ctx.device
                    && a.state == AgentState::Running
                    && hosts_by_source.contains_key(a.id.source().as_str())
                    && !self.is_tracked_managed_agent(&a.id)
            })
            .map(|a| (a, false))
            .collect();
        // Check primary-host running sessions before secondary-host running sessions so a slow
        // secondary backend cannot consume the pass budget ahead of the configured primary host.
        if let Some(primary) = primary_source {
            candidates.sort_by_key(|(a, _)| a.id.source() != primary);
        }
        let mut seen_ids: BTreeSet<AgentId> =
            candidates.iter().map(|(a, _)| a.id.clone()).collect();

        // On full reconcile passes, also check `idle` local interactive agents: prioritize those
        // owning an active task (`doing`, `review`, or `blocked`) first, then fill remaining slots
        // (rotating across passes by agent id) with non-paused, non-managed local idle agents
        // across all attached hosts that own no active task so finished workers and
        // settled/archived/deleted/worktree-removed interactive sessions transition to `ended`
        // promptly without live interactive sessions starving older finished sessions. Fetch
        // `GET /v1/agents?state=idle` first and filter before issuing owner-filtered task probes,
        // so devices without local idle interactive agents issue zero task queries and global
        // 200-task status listings cannot truncate active owners.
        if include_idle_owners && candidates.len() < LOCAL_INTERACTIVE_SYNC_LIMIT {
            let idle_remaining =
                sync_deadline.saturating_duration_since(tokio::time::Instant::now());
            if !idle_remaining.is_zero() {
                match tokio::time::timeout(
                    idle_remaining,
                    self.client()
                        .agents_with_state(None, Some(AgentState::Idle)),
                )
                .await
                {
                    Ok(Ok(idle_agents)) => {
                        for a in &idle_agents {
                            known_parent_links.push((
                                a.id.clone(),
                                a.effective_parent_agent(),
                                false,
                            ));
                        }
                        let mut local_idle: Vec<Agent> = idle_agents
                            .into_iter()
                            .filter(|info| {
                                info.device == self.ctx.device
                                    && info.state == AgentState::Idle
                                    && hosts_by_source.contains_key(info.id.source().as_str())
                                    && info.paused_until.is_none_or(|until| until <= now)
                                    && !seen_ids.contains(&info.id)
                                    && !self.is_tracked_managed_agent(&info.id)
                            })
                            .collect();
                        local_idle.sort_by(|a, b| {
                            b.last_seen.cmp(&a.last_seen).then_with(|| a.id.cmp(&b.id))
                        });
                        let mut non_owner_idle: Vec<Agent> = Vec::new();
                        // Reserve at least half of the remaining sync budget for host session
                        // checks and state updates so a large idle backlog cannot spend the
                        // whole budget on owner-task probes and sync zero sessions.
                        let probe_remaining =
                            sync_deadline.saturating_duration_since(tokio::time::Instant::now());
                        let probe_deadline = tokio::time::Instant::now() + probe_remaining / 2;
                        let mut local_idle_iter = local_idle.into_iter();
                        while let Some(info) = local_idle_iter.next() {
                            if candidates.len() >= LOCAL_INTERACTIVE_SYNC_LIMIT {
                                break;
                            }
                            if !seen_ids.insert(info.id.clone()) {
                                continue;
                            }
                            let remaining = probe_deadline
                                .saturating_duration_since(tokio::time::Instant::now());
                            if remaining.is_zero() {
                                tracing::debug!(
                                    "local interactive idle-owner probe reached its half-budget ({}s total); deferring remaining probes to rotated idle checks",
                                    LOCAL_INTERACTIVE_SYNC_BUDGET.as_secs()
                                );
                                non_owner_idle.push(info);
                                for rest in local_idle_iter {
                                    if seen_ids.insert(rest.id.clone()) {
                                        non_owner_idle.push(rest);
                                    }
                                }
                                break;
                            }
                            let query = TaskQuery {
                                owner: Some(info.id.clone()),
                                closed: Some(false),
                                limit: Some(1),
                                ..Default::default()
                            };
                            match tokio::time::timeout(remaining, self.client().tasks(&query)).await
                            {
                                Ok(Ok(tasks)) => {
                                    if tasks.iter().any(|task| {
                                        task.owner.as_ref() == Some(&info.id)
                                            && matches!(
                                                task.status,
                                                TaskStatus::Doing
                                                    | TaskStatus::Review
                                                    | TaskStatus::Blocked
                                            )
                                    }) {
                                        candidates.push((info, false));
                                    } else {
                                        non_owner_idle.push(info);
                                    }
                                }
                                Ok(Err(err)) => {
                                    tracing::debug!(
                                        "checking active tasks for idle local interactive agent {}: {err:#}",
                                        info.id
                                    );
                                    non_owner_idle.push(info);
                                }
                                Err(_) => {
                                    tracing::debug!(
                                        "local interactive idle-owner probe reached its half-budget ({}s total); deferring remaining probes to rotated idle checks",
                                        LOCAL_INTERACTIVE_SYNC_BUDGET.as_secs()
                                    );
                                    non_owner_idle.push(info);
                                    for rest in local_idle_iter {
                                        if seen_ids.insert(rest.id.clone()) {
                                            non_owner_idle.push(rest);
                                        }
                                    }
                                    break;
                                }
                            }
                        }
                        if candidates.len() < LOCAL_INTERACTIVE_SYNC_LIMIT {
                            if non_owner_idle.is_empty() {
                                self.local_interactive_idle_non_owner_cursor = None;
                            } else {
                                non_owner_idle.sort_by(|a, b| a.id.cmp(&b.id));
                                let start = self
                                    .local_interactive_idle_non_owner_cursor
                                    .as_ref()
                                    .map_or(0, |cursor| {
                                        let idx =
                                            non_owner_idle.partition_point(|a| &a.id <= cursor);
                                        if idx >= non_owner_idle.len() { 0 } else { idx }
                                    });
                                non_owner_idle.rotate_left(start);
                                let remaining_slots =
                                    LOCAL_INTERACTIVE_SYNC_LIMIT - candidates.len();
                                candidates.extend(
                                    non_owner_idle
                                        .into_iter()
                                        .take(remaining_slots)
                                        .map(|agent| (agent, true)),
                                );
                            }
                        }
                    }
                    Ok(Err(err)) => {
                        tracing::debug!("listing idle agents for local interactive sync: {err:#}");
                    }
                    Err(_) => {
                        tracing::debug!(
                            "local interactive idle agent listing reached its {}s budget; deferring idle-owner checks",
                            LOCAL_INTERACTIVE_SYNC_BUDGET.as_secs()
                        );
                    }
                }
            }
        }

        let mut synced = 0usize;
        let mut failed_sources: BTreeSet<&'static str> = BTreeSet::new();
        for (agent, is_non_owner_idle) in candidates.into_iter().take(LOCAL_INTERACTIVE_SYNC_LIMIT)
        {
            let source = agent.id.source().as_str();
            if failed_sources.contains(source) {
                continue;
            }
            let Some(host) = hosts_by_source.get(source) else {
                continue;
            };
            let host_kind = host.kind();
            let host_native_key = host.native_id_key();
            let remaining = sync_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                tracing::debug!(
                    "local interactive agent sync reached its {}s budget; deferring remaining checks",
                    LOCAL_INTERACTIVE_SYNC_BUDGET.as_secs()
                );
                break;
            }
            let session_id = agent.id.native();
            let check_timeout = self.timing.thread_check.min(remaining);
            let info = match tokio::time::timeout(check_timeout, host.session_info(session_id))
                .await
            {
                Ok(Ok(info)) => {
                    if is_non_owner_idle {
                        self.local_interactive_idle_non_owner_cursor = Some(agent.id.clone());
                    }
                    info
                }
                Ok(Err(err)) => {
                    tracing::debug!(
                        "checking local {host_kind} session {session_id}: {err:#}; stopping {host_kind} sync for this pass"
                    );
                    failed_sources.insert(source);
                    if failed_sources.len() == hosts_by_source.len() {
                        break;
                    }
                    continue;
                }
                Err(_) => {
                    tracing::debug!(
                        "timed out checking local {host_kind} session {session_id}; stopping {host_kind} sync for this pass"
                    );
                    failed_sources.insert(source);
                    if failed_sources.len() == hosts_by_source.len() {
                        break;
                    }
                    continue;
                }
            };
            let unseen = now - agent.last_seen;
            let paused_future = agent.paused_until.is_some_and(|until| until > now);
            let delegate_live = has_live_delegate(&known_parent_links, &agent.id);
            let may_end = !paused_future && !delegate_live;
            let desired: Option<(AgentState, &'static str)> = match info {
                Some(ref t) if may_end && t.archived && !t.busy => {
                    Some((AgentState::Ended, "interactive session is archived"))
                }
                Some(ref t)
                    if may_end
                        && t.settled
                        && !t.busy
                        && t.pending_requests == 0
                        && !t.has_watched_pr
                        && unseen >= LOCAL_INTERACTIVE_IDLE_GRACE =>
                {
                    Some((AgentState::Ended, "interactive session is settled"))
                }
                Some(ref t)
                    if may_end
                        && !t.busy
                        && t.worktree.as_deref().is_some_and(crate::t3::folder_gone)
                        && unseen >= LOCAL_INTERACTIVE_IDLE_GRACE =>
                {
                    Some((AgentState::Ended, "interactive session worktree is gone"))
                }
                Some(ref t)
                    if agent.state == AgentState::Running
                        && !t.busy
                        && t.runs.unwrap_or(0) > 0
                        && unseen >= LOCAL_INTERACTIVE_IDLE_GRACE
                        && !paused_future =>
                {
                    Some((AgentState::Idle, "interactive session is no longer busy"))
                }
                None if may_end
                    && agent.native_ids.contains_key(host_native_key)
                    && unseen >= LOCAL_INTERACTIVE_IDLE_GRACE =>
                {
                    Some((AgentState::Ended, "interactive session no longer exists"))
                }
                _ => None,
            };
            let Some((target_state, reason)) = desired else {
                continue;
            };
            let token_usage = {
                let token_timeout = LOCAL_INTERACTIVE_TOKEN_READ_TIMEOUT
                    .min(sync_deadline.saturating_duration_since(tokio::time::Instant::now()));
                if token_timeout.is_zero() {
                    None
                } else {
                    let session_since =
                        state::load_agent(&self.ctx.home, &agent.id).session_started_at;
                    match tokio::time::timeout(
                        token_timeout,
                        host.read_session_token_usage(session_id, session_since, Some(now)),
                    )
                    .await
                    {
                        Ok(usage) => usage.map(board_proto::TokenUsage::from),
                        Err(_) => {
                            tracing::debug!(
                                "timed out reading local {host_kind} tokens for {} after {}ms",
                                agent.id,
                                token_timeout.as_millis()
                            );
                            None
                        }
                    }
                }
            };
            if target_state == AgentState::Ended
                && let Some(surfaced_raw) = agent.native_ids.get("surfaced_task")
                && let Ok(surfaced_task_id) = surfaced_raw.parse::<TaskId>()
            {
                let as_agent = self.client().with_agent(Some(agent.id.clone()));
                let detail = match as_agent.task(&surfaced_task_id).await {
                    Ok(detail) => Some(detail),
                    Err(err)
                        if crate::client::error_code(&err)
                            == Some(board_proto::ErrorCode::NotFound)
                            || err
                                .chain()
                                .find_map(|c| c.downcast_ref::<crate::client::ServerError>())
                                .is_some_and(|s| {
                                    s.code() == board_proto::ErrorCode::NotFound
                                        || s.status == reqwest::StatusCode::NOT_FOUND
                                }) =>
                    {
                        tracing::debug!(
                            "surfaced task {surfaced_task_id} for ended session {} no longer exists (404); marking agent ended",
                            agent.id
                        );
                        None
                    }
                    Err(err) => {
                        tracing::warn!(
                            "fetching surfaced task {surfaced_task_id} for ended session {} failed: {err:#}; deferring Ended state to retry",
                            agent.id
                        );
                        continue;
                    }
                };
                if let Some(detail) = detail
                    && detail.task.status == TaskStatus::Doing
                    && detail.task.owner.as_ref() == Some(&agent.id)
                {
                    let open_ask_id = detail
                        .asks
                        .iter()
                        .find(|a| a.status == board_proto::AskStatus::Open)
                        .map(|a| a.id);
                    if let Some(ask_id) = open_ask_id {
                        let blocked_reason = format!(
                            "surfaced interactive session {} ended ({reason}) while ask #{ask_id} is still open",
                            agent.id
                        );
                        if let Err(err) = as_agent
                            .update_task(
                                &surfaced_task_id,
                                &UpdateTask {
                                    agent: Some(board_proto::RequestActor::Agent(agent.id.clone())),
                                    version: detail.task.version,
                                    status: Some(TaskStatus::Blocked),
                                    title: None,
                                    body: None,
                                    acceptance: None,
                                    priority: None,
                                    blockers: None,
                                    blocked_reason: Some(blocked_reason),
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
                        {
                            tracing::warn!(
                                "parking surfaced task {surfaced_task_id} as blocked for ended session {} failed: {err:#}; deferring Ended state to retry",
                                agent.id
                            );
                            continue;
                        }
                        let note_text = format!(
                            "Surfaced interactive session {} ended at {} ({reason}) while ask #{ask_id} remains open; parked {surfaced_task_id} as blocked.",
                            agent.id,
                            now.to_rfc3339()
                        );
                        if let Err(err) = as_agent
                            .add_note(
                                &surfaced_task_id,
                                &AddNote {
                                    agent: agent.id.clone(),
                                    kind: NoteKind::Note,
                                    text: note_text,
                                },
                            )
                            .await
                        {
                            tracing::warn!(
                                "recording Trail Rule note for blocked surfaced task {surfaced_task_id} (session {}): {err:#}",
                                agent.id
                            );
                        }
                    } else {
                        if let Err(err) = as_agent.task_action(&surfaced_task_id, "release").await {
                            tracing::warn!(
                                "releasing surfaced task {surfaced_task_id} for ended session {} failed: {err:#}; deferring Ended state to retry",
                                agent.id
                            );
                            continue;
                        }
                        let note_text = format!(
                            "Surfaced interactive session {} ended at {} ({reason}); released {surfaced_task_id} back to open for autopilot.",
                            agent.id,
                            now.to_rfc3339()
                        );
                        if let Err(err) = as_agent
                            .add_note(
                                &surfaced_task_id,
                                &AddNote {
                                    agent: agent.id.clone(),
                                    kind: NoteKind::Note,
                                    text: note_text,
                                },
                            )
                            .await
                        {
                            tracing::warn!(
                                "recording Trail Rule note for released surfaced task {surfaced_task_id} (session {}): {err:#}",
                                agent.id
                            );
                        }
                    }
                }
            }
            let update = board_proto::AgentStateUpdate {
                state: target_state,
                paused_until: None,
                said: None,
                token_usage,
                stop: None,
            };
            match self
                .client()
                .with_agent(Some(agent.id.clone()))
                .set_state(&agent.id, &update)
                .await
            {
                Ok(_) => {
                    let _ = self
                        .db
                        .remove_resource(&format!("interactive:{}", agent.id));
                    tracing::info!(
                        "synced local {host_kind} agent {} ({:?} -> {:?}): {reason}",
                        agent.id,
                        agent.state,
                        target_state
                    );
                    synced += 1;
                }
                Err(err) => {
                    tracing::debug!(
                        "updating local {host_kind} agent {} to {:?}: {err:#}",
                        agent.id,
                        target_state
                    );
                }
            }
        }
        synced
    }

    /// Reconciles local standalone `antigravity:` sessions recorded in
    /// `$BOARD_HOME/state/antigravity-pids/<pid>.json` whose `agy` / `antigravity` process
    /// has exited. Antigravity defines no `SessionEnd` hook, so exited standalone sessions
    /// would otherwise remain `idle` (or `running`) until server-side `end_unseen`.
    ///
    /// Performs zero network I/O when no PID handoff files exist or all recorded processes
    /// remain live. Skips sessions still backed by another live PID, tracked managed runs,
    /// sessions waiting on a future usage-limit reset (`paused_until > now`), and sessions
    /// seen within the 5-second exit grace window.
    pub async fn reconcile_local_antigravity_agents(&mut self, now: Timestamp) -> usize {
        self.reconcile_local_antigravity_agents_with(
            now,
            crate::process_identity::is_process_exited,
        )
        .await
    }

    /// [`Self::reconcile_local_antigravity_agents`] with an injectable process-exit check
    /// for deterministic testing.
    pub async fn reconcile_local_antigravity_agents_with<F>(
        &mut self,
        now: Timestamp,
        is_exited: F,
    ) -> usize
    where
        F: Fn(u32, Option<&crate::process_identity::ProcessIdentity>) -> bool,
    {
        const LOCAL_AGY_EXIT_GRACE: TimeDelta = TimeDelta::seconds(5);
        const LOCAL_AGY_SYNC_BUDGET: Duration = Duration::from_secs(5);

        let records = state::list_antigravity_pid_agents(&self.ctx.home);
        if records.is_empty() {
            return 0;
        }
        let mut live_agents: BTreeSet<AgentId> = BTreeSet::new();
        let mut exited: Vec<(u32, state::AntigravityPidAgent)> = Vec::new();
        for (pid, rec) in records {
            if rec.agent.source() != AgentSource::Antigravity {
                continue;
            }
            if is_exited(pid, rec.process.as_ref()) {
                exited.push((pid, rec));
            } else {
                live_agents.insert(rec.agent);
            }
        }
        if exited.is_empty() {
            return 0;
        }

        let mut exited_by_agent: BTreeMap<AgentId, Vec<(u32, state::AntigravityPidAgent)>> =
            BTreeMap::new();
        for (pid, rec) in exited {
            if live_agents.contains(&rec.agent) {
                let _ = state::remove_antigravity_pid_agent_if_matches(
                    &self.ctx.home,
                    pid,
                    &rec.agent,
                    rec.process.as_ref(),
                );
                continue;
            }
            if self.is_tracked_managed_agent(&rec.agent) {
                continue;
            }
            exited_by_agent
                .entry(rec.agent.clone())
                .or_default()
                .push((pid, rec));
        }
        if exited_by_agent.is_empty() {
            return 0;
        }

        let deadline = tokio::time::Instant::now() + LOCAL_AGY_SYNC_BUDGET;
        let running = match tokio::time::timeout(
            deadline.saturating_duration_since(tokio::time::Instant::now()),
            self.client()
                .agents_with_state(None, Some(AgentState::Running)),
        )
        .await
        {
            Ok(Ok(list)) => list,
            Ok(Err(err)) => {
                tracing::debug!("listing running agents for local Antigravity sync: {err:#}");
                return 0;
            }
            Err(_) => {
                tracing::debug!("timed out listing running agents for local Antigravity sync");
                return 0;
            }
        };
        let idle = match tokio::time::timeout(
            deadline.saturating_duration_since(tokio::time::Instant::now()),
            self.client()
                .agents_with_state(None, Some(AgentState::Idle)),
        )
        .await
        {
            Ok(Ok(list)) => list,
            Ok(Err(err)) => {
                tracing::debug!("listing idle agents for local Antigravity sync: {err:#}");
                return 0;
            }
            Err(_) => {
                tracing::debug!("timed out listing idle agents for local Antigravity sync");
                return 0;
            }
        };

        let mut active_local: BTreeMap<AgentId, Agent> = BTreeMap::new();
        for agent in running.into_iter().chain(idle) {
            if agent.device == self.ctx.device
                && agent.id.source() == AgentSource::Antigravity
                && matches!(agent.state, AgentState::Running | AgentState::Idle)
            {
                active_local.insert(agent.id.clone(), agent);
            }
        }

        let mut synced = 0usize;
        for (agent_id, pid_recs) in exited_by_agent {
            let Some(agent) = active_local.get(&agent_id) else {
                // Already ended, paused, or not registered on this device: drop stale dead PID
                // handoff files so future passes skip them.
                for (pid, rec) in pid_recs {
                    let _ = state::remove_antigravity_pid_agent_if_matches(
                        &self.ctx.home,
                        pid,
                        &rec.agent,
                        rec.process.as_ref(),
                    );
                }
                continue;
            };
            if agent.paused_until.is_some_and(|until| until > now) {
                continue;
            }
            if now - agent.last_seen < LOCAL_AGY_EXIT_GRACE {
                continue;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let update = board_proto::AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            };
            match tokio::time::timeout(
                remaining,
                self.client()
                    .with_agent(Some(agent.id.clone()))
                    .set_state(&agent.id, &update),
            )
            .await
            {
                Ok(Ok(_)) => {
                    for (pid, rec) in pid_recs {
                        let _ = state::remove_antigravity_pid_agent_if_matches(
                            &self.ctx.home,
                            pid,
                            &rec.agent,
                            rec.process.as_ref(),
                        );
                    }
                    let _ = self
                        .db
                        .remove_resource(&format!("interactive:{}", agent.id));
                    tracing::info!(
                        "synced local standalone Antigravity agent {} ({:?} -> Ended): process exited",
                        agent.id,
                        agent.state,
                    );
                    synced += 1;
                }
                Ok(Err(err)) => {
                    tracing::debug!(
                        "updating exited local Antigravity agent {} to Ended: {err:#}",
                        agent.id
                    );
                }
                Err(_) => {
                    tracing::debug!(
                        "timed out updating exited local Antigravity agent {} to Ended",
                        agent.id
                    );
                    break;
                }
            }
        }
        synced
    }

    /// True when `agent_id` belongs to an active managed run tracked by this daemon.
    pub(super) fn is_tracked_managed_agent(&self, agent_id: &AgentId) -> bool {
        let native = agent_id.native();
        self.state.managed_runs.values().any(|r| {
            r.agent_id.as_ref() == Some(agent_id) || r.native_id.as_deref() == Some(native)
        }) || self
            .state
            .workers
            .values()
            .any(|w| w.agent_id.as_ref() == Some(agent_id) || w.thread.as_deref() == Some(native))
            || self.state.judges.iter().any(|j| {
                j.agent_id.as_ref() == Some(agent_id) || j.thread.as_deref() == Some(native)
            })
    }
}
