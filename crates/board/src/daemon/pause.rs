//! Paused-board interruption and stopped-thread resumption.

use super::*;

/// Whether a local T3 thread's current turn started at or after `paused_at` (for example a
/// user prompt submitted after the board paused, which hooks let proceed after showing the
/// hold line). Mirrors [`state::AgentLocal::halted`].
pub(super) fn turn_started_after_pause(
    local: &state::AgentLocal,
    paused_at: Option<Timestamp>,
) -> bool {
    let seen = local.turn_seen_at.or(local.last_turn_seen_at);
    let told = local.hold_told || local.last_turn_hold_told;
    match (paused_at, seen) {
        (Some(paused), Some(turn)) => turn >= paused,
        (Some(paused), None) => {
            local.turn_started.is_some_and(|started| started >= paused)
                || (told && local.held_since.is_none_or(|hs| hs >= paused))
        }
        (None, _) => told,
    }
}

impl Daemon {
    /// Sends a best-effort stop record to `POST /v1/agents/{id}/state` so the server updates
    /// the interrupted agent to `state` (`ended` for cancelled ACP managed runs, `idle` for
    /// T3 runs and threads) and adds a durable stop note (time, cause, thread link,
    /// `closing step ran: no`) to every task the agent owns in `doing` (`agent-board-619`).
    pub(super) async fn record_agent_stop_on_server(
        &self,
        agent_id: &AgentId,
        state: AgentState,
        board: &BoardSlug,
        cause: &str,
        thread_link: Option<String>,
        now: Timestamp,
    ) {
        let valid_link = thread_link.filter(|link| {
            link.starts_with(board_proto::T3_LINK_PREFIX)
                && link.len() > board_proto::T3_LINK_PREFIX.len()
                && !link.chars().any(char::is_whitespace)
        });
        let update = board_proto::AgentStateUpdate {
            state,
            paused_until: None,
            said: None,
            token_usage: None,
            stop: Some(board_proto::AgentStopRecord {
                cause: cause.to_owned(),
                closing_step_ran: false,
                at: Some(now),
                thread_link: valid_link,
                boards: vec![board.clone()],
            }),
        };
        if let Err(err) = self
            .client()
            .with_agent(Some(agent_id.clone()))
            .set_state(agent_id, &update)
            .await
        {
            tracing::warn!(
                "recording stop note on server for interrupted agent {agent_id} on {board}: {err:#}"
            );
        }
    }

    /// Re-arms `pause_interrupts` for `slug` when it returns to [`BoardStatus::Active`] and
    /// queues a [`WakeAbout::Resumed`] wake-up for each live stopped thread (`agent-board-619`).
    pub(super) fn resume_stopped_threads(&mut self, slug: &BoardSlug, now: Timestamp) {
        let Some(entry) = self.state.pause_interrupts.remove(slug) else {
            return;
        };
        let _ = self
            .db
            .save_kv_json("pause_interrupts", &self.state.pause_interrupts, now);
        for (agent, stopped) in entry.stopped_threads {
            if entry.cancelled_run_threads.contains(agent.native()) {
                continue;
            }
            self.queue(
                agent,
                Wake {
                    board: slug.clone(),
                    about: WakeAbout::Resumed {
                        stopped_at: stopped.stopped_at,
                        cause: stopped.cause,
                        closing_step_ran: stopped.closing_step_ran,
                    },
                    queued_at: now,
                    forwarded: false,
                    resent: false,
                },
            );
        }
    }

    /// Re-arms pause-interruption state for boards that left [`BoardStatus::Paused`] (queuing
    /// resume wake-ups for boards that returned to [`BoardStatus::Active`]) and cancels or
    /// interrupts active managed runs and held T3 threads on this device for every currently
    /// paused board (`agent-board-696`, `agent-board-619`).
    pub(super) async fn reconcile_paused_boards(&mut self, boards: &[Board], now: Timestamp) {
        let left_pause: Vec<(BoardSlug, bool)> = self
            .state
            .pause_interrupts
            .keys()
            .filter(|slug| {
                !self
                    .boards
                    .get(*slug)
                    .is_some_and(|b| b.status == BoardStatus::Paused)
            })
            .map(|slug| {
                let active = self
                    .boards
                    .get(slug)
                    .is_some_and(|b| b.status == BoardStatus::Active);
                (slug.clone(), active)
            })
            .collect();
        let mut removed_non_active = false;
        for (slug, became_active) in left_pause {
            if became_active {
                self.resume_stopped_threads(&slug, now);
            } else if self.state.pause_interrupts.remove(&slug).is_some() {
                removed_non_active = true;
            }
        }
        if removed_non_active {
            let _ = self
                .db
                .save_kv_json("pause_interrupts", &self.state.pause_interrupts, now);
        }
        for board in boards {
            if board.status == BoardStatus::Paused {
                self.interrupt_for_paused_board(&board.slug, board.paused_at, false, now)
                    .await;
            }
        }
    }

    /// Cancels active managed runs and interrupts held running T3 threads on this device for
    /// paused `board`, at most once per pause spell (`agent-board-696`).
    pub(super) async fn interrupt_for_paused_board(
        &mut self,
        board: &BoardSlug,
        observed_paused_at: Option<Timestamp>,
        from_event: bool,
        now: Timestamp,
    ) {
        let mut pause_state_dirty = false;
        let mut board_paused_at = {
            let entry = self
                .state
                .pause_interrupts
                .entry(board.clone())
                .or_insert_with(|| {
                    pause_state_dirty = true;
                    PauseInterruptState {
                        paused_at: observed_paused_at,
                        runs: BTreeSet::new(),
                        threads: BTreeSet::new(),
                        cancelled_run_threads: BTreeSet::new(),
                        stopped_threads: BTreeMap::new(),
                    }
                });
            if let Some(ts) = observed_paused_at {
                match entry.paused_at {
                    Some(prev) if ts > prev => {
                        entry.paused_at = Some(ts);
                        entry.runs.clear();
                        entry.threads.clear();
                        entry.cancelled_run_threads.clear();
                        entry.stopped_threads.clear();
                        pause_state_dirty = true;
                    }
                    None => {
                        entry.paused_at = Some(ts);
                        pause_state_dirty = true;
                    }
                    _ => {}
                }
            }
            entry.paused_at
        };

        // 1. Cancel active managed runs for `board` on this device via `Runner::cancel`.
        let runs_to_cancel: Vec<(RunId, ManagedRun)> = self
            .state
            .managed_runs
            .iter()
            .filter(|(rid, run)| {
                run.board == *board
                    && !self
                        .state
                        .pause_interrupts
                        .get(board)
                        .is_some_and(|s| s.runs.contains(*rid))
            })
            .map(|(rid, run)| (rid.clone(), run.clone()))
            .collect();

        let mut managed_changed = false;
        let reason = format!("board {board} paused on {}", self.ctx.device);
        let attached_hosts = self.reconcile_interactive_hosts_map();
        let interactive_kinds: BTreeSet<&'static str> =
            attached_hosts.values().map(|h| h.kind()).collect();
        for (run_id, run) in runs_to_cancel {
            if let Some(entry) = self.state.pause_interrupts.get_mut(board) {
                entry.runs.insert(run_id.clone());
                if interactive_kinds.contains(run.runner.as_str())
                    && let Some(ref nid) = run.native_id
                {
                    entry.threads.insert(nid.clone());
                    entry.cancelled_run_threads.insert(nid.clone());
                }
                pause_state_dirty = true;
            }
            let _ = self.flush_run_events_for(&run_id, now).await;

            // Trail Rule ("Record before you act"): persist drop record BEFORE invoking
            // `Runner::cancel` or mutating server/local run state.
            self.record_drop(
                "board_paused_cancel_run",
                Some(board),
                run.task_id.as_ref(),
                run.agent_id.as_ref(),
                &reason,
                serde_json::json!({
                    "run_id": run_id,
                    "kind": run.kind,
                    "runner": run.runner,
                    "native_id": run.native_id,
                    "paused_at": board_paused_at,
                }),
                now,
            );

            let target = run.native_id.as_deref().and_then(|nid| {
                let runner = self
                    .runners
                    .resolve(Some(&run.runner))
                    .or_else(|_| self.runners.resolve(None))
                    .ok()?;
                let mut handle = RunHandle::new(&run.runner, nid);
                if let Some(wd) = &run.worktree_path {
                    handle = handle.with_workdir(wd);
                }
                if let Some(aid) = &run.agent_id {
                    handle = handle.with_agent_id(aid.clone());
                }
                Some((runner, handle))
            });

            if let Some((ref runner, ref handle)) = target {
                let cancel_outcome =
                    tokio::time::timeout(WAKE_SEND_TIMEOUT, runner.cancel(handle, &reason)).await;
                self.invalidate_interactive_running_cache();
                match cancel_outcome {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        let kind = if err.downcast_ref::<CancelUnsupported>().is_some() {
                            "board_paused_cancel_unsupported"
                        } else {
                            "board_paused_cancel_failed"
                        };
                        tracing::warn!(
                            "cancelling managed run {run_id} for paused board {board}: {err:#}"
                        );
                        self.record_drop(
                            kind,
                            Some(board),
                            run.task_id.as_ref(),
                            run.agent_id.as_ref(),
                            &format!("runner cancel failed on board pause: {err:#}"),
                            serde_json::json!({
                                "run_id": run_id,
                                "runner": run.runner,
                                "native_id": run.native_id,
                            }),
                            now,
                        );
                        continue;
                    }
                    Err(_) => {
                        tracing::warn!(
                            "cancelling managed run {run_id} for paused board {board} timed out after {}s",
                            WAKE_SEND_TIMEOUT.as_secs()
                        );
                        self.record_drop(
                            "board_paused_cancel_failed",
                            Some(board),
                            run.task_id.as_ref(),
                            run.agent_id.as_ref(),
                            &format!(
                                "runner cancel timed out after {}s on board pause",
                                WAKE_SEND_TIMEOUT.as_secs()
                            ),
                            serde_json::json!({
                                "run_id": run_id,
                                "runner": run.runner,
                                "native_id": run.native_id,
                            }),
                            now,
                        );
                        continue;
                    }
                }
                let _ = self.flush_run_events_for(&run_id, now).await;
            }

            let mut collected_usage = match target.as_ref() {
                Some((runner, handle)) => runner
                    .collect_token_usage(handle)
                    .await
                    .filter(RunTokenUsage::is_non_zero),
                None => None,
            };
            if let Some((ref runner, ref handle)) = target {
                let _ = tokio::time::timeout(Duration::from_secs(2), runner.close(handle)).await;
            }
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

            let expected_from = if run.waiting_external {
                RunState::WaitingExternal
            } else {
                RunState::Running
            };
            let clipped_reason = clip_run_reason(&reason);
            match self
                .patch_run_terminal(
                    &run_id,
                    expected_from,
                    RunState::Cancelled,
                    Some(clipped_reason.clone()),
                    collected_usage,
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
                Err(err) => {
                    tracing::warn!(
                        "patching paused-cancelled run {run_id} on server failed: {err:#}; deferring terminal sync"
                    );
                    self.defer_local_run_terminal_sync(
                        &run_id,
                        &PendingTerminalSync {
                            server_state: RunState::Cancelled,
                            local_state: LocalRunState::Cancelled,
                            reason: Some(clipped_reason),
                            outcome: collected_usage.map(|u| u.to_outcome_json()),
                        },
                        true,
                        Some(local_run_from_managed(&run, now)),
                        now,
                    );
                }
            }
            let _ = self.db.remove_resource(&format!("run:{run_id}"));
            if let Some(ref agent_id) = run.agent_id {
                let target_state = if run.runner == "acp" {
                    AgentState::Ended
                } else {
                    AgentState::Idle
                };
                self.record_agent_stop_on_server(agent_id, target_state, board, &reason, None, now)
                    .await;
            }
            self.state.managed_runs.remove(&run_id);
            managed_changed = true;
            let _ = self.enqueue_transcript_archive(&run_id, Some(run.board.clone()), now);
            if let Some(wt_id) = run.worktree_id.as_deref() {
                self.cleanup_worktree(wt_id, now).await;
            }
        }
        if managed_changed {
            self.sync_resource_ledger(now);
            let _ = self
                .db
                .save_kv_json("managed_runs", &self.state.managed_runs, now);
            self.notify_archive_worker();
        }

        // 2. Interrupt held running interactive sessions for `board` on this device via
        //    `InteractiveHost::interrupt` across all attached interruptible hosts (primary +
        //    `extra_interactive_hosts`), skipping hosts that advertise `supports_interrupt = false`
        //    (such as Orca v1.4.323).
        let interruptible_hosts: Vec<Arc<dyn InteractiveHost>> = attached_hosts
            .values()
            .filter(|h| h.capabilities().supports_interrupt)
            .cloned()
            .collect();
        if !interruptible_hosts.is_empty() {
            let mut held_roots: BTreeSet<AgentId> = BTreeSet::new();
            let mut local_legacy_sessions: BTreeSet<AgentId> = BTreeSet::new();

            let board_obj = match self.boards.get(board).cloned() {
                Some(b) => Some(b),
                None => self.client().board(board).await.ok(),
            };
            if let Some(ref b) = board_obj {
                if board_paused_at.is_none() && b.paused_at.is_some() {
                    board_paused_at = b.paused_at;
                    if let Some(entry) = self.state.pause_interrupts.get_mut(board) {
                        entry.paused_at = b.paused_at;
                        pause_state_dirty = true;
                    }
                }
                if let Some(ref coord) = b.coordinator
                    && coord.source() != AgentSource::Dispatch
                {
                    held_roots.insert(coord.clone());
                }
            }
            let query_doing_tasks =
                from_event || board_obj.as_ref().is_none_or(|b| b.counts.doing > 0);
            if query_doing_tasks
                && let Ok(doing_tasks) = self
                    .client()
                    .tasks(&TaskQuery {
                        board: Some(board.clone()),
                        status: Some(TaskStatus::Doing),
                        limit: Some(200),
                        ..Default::default()
                    })
                    .await
            {
                for task in doing_tasks {
                    if let Some(owner) = task.owner {
                        held_roots.insert(owner);
                    }
                }
            }
            for host in attached_hosts.values() {
                let host_kind = host.kind();
                let src_prefix = host.agent_source().as_str();
                let is_interruptible = host.capabilities().supports_interrupt;
                for (task, worker) in &self.state.workers {
                    if task.board() == *board
                        && worker.runner.as_deref().unwrap_or("t3") == host_kind
                        && let Some(ref tid) = worker.thread
                        && let Ok(aid) = format!("{src_prefix}:{tid}").parse::<AgentId>()
                    {
                        held_roots.insert(aid.clone());
                        if is_interruptible {
                            local_legacy_sessions.insert(aid);
                        }
                    }
                }
                for judge in &self.state.judges {
                    if judge.board == *board
                        && judge.runner.as_deref().unwrap_or("t3") == host_kind
                        && let Some(ref tid) = judge.thread
                        && let Ok(aid) = format!("{src_prefix}:{tid}").parse::<AgentId>()
                    {
                        held_roots.insert(aid.clone());
                        if is_interruptible {
                            local_legacy_sessions.insert(aid);
                        }
                    }
                }
            }

            if !held_roots.is_empty() {
                let running_agents = match self
                    .client()
                    .agents_with_state(None, Some(AgentState::Running))
                    .await
                {
                    Ok(list) => list,
                    Err(err) => {
                        tracing::debug!(
                            "listing running agents for paused board {board} interrupt: {err:#}"
                        );
                        Vec::new()
                    }
                };
                let by_id: BTreeMap<AgentId, Agent> = running_agents
                    .iter()
                    .map(|a| (a.id.clone(), a.clone()))
                    .collect();

                for host in interruptible_hosts {
                    let host_kind = host.kind();
                    let host_source = host.agent_source();
                    let mut candidates: Vec<(AgentId, String)> = Vec::new();
                    let mut seen_sessions: BTreeSet<String> = BTreeSet::new();

                    for agent in &running_agents {
                        if agent.device != self.ctx.device || agent.id.source() != host_source {
                            continue;
                        }
                        if self
                            .is_agent_held_by_roots(agent, &held_roots, &by_id)
                            .await
                        {
                            let sid = agent.id.native().to_owned();
                            if seen_sessions.insert(sid.clone()) {
                                candidates.push((agent.id.clone(), sid));
                            }
                        }
                    }
                    for root in &held_roots {
                        if root.source() != host_source {
                            continue;
                        }
                        let sid = root.native().to_owned();
                        if seen_sessions.contains(&sid) {
                            continue;
                        }
                        if local_legacy_sessions.contains(root) {
                            seen_sessions.insert(sid.clone());
                            candidates.push((root.clone(), sid));
                        } else if let Ok(agent) = self.client().agent_info(root).await
                            && agent.device == self.ctx.device
                            && agent.state != AgentState::Ended
                        {
                            seen_sessions.insert(sid.clone());
                            candidates.push((agent.id, sid));
                        }
                    }

                    for (agent_id, session_id) in candidates {
                        if self
                            .state
                            .pause_interrupts
                            .get(board)
                            .is_some_and(|s| s.threads.contains(&session_id))
                        {
                            continue;
                        }
                        let local = state::load_agent(&self.ctx.home, &agent_id);
                        if local.scheduled_thread || host.is_scheduled_session(&session_id) {
                            continue;
                        }
                        let info = match tokio::time::timeout(
                            self.timing.thread_check,
                            host.session_info(&session_id),
                        )
                        .await
                        {
                            Ok(Ok(Some(info))) if info.runnable(None) && info.busy => info,
                            _ => continue,
                        };
                        let effective_paused_at = board_paused_at.or(local.held_since);
                        if turn_started_after_pause(&local, effective_paused_at) {
                            tracing::debug!(
                                "skipping pause interrupt of held {host_kind} session {session_id} on {board}: \
                                 turn started after pause ({effective_paused_at:?})"
                            );
                            continue;
                        }
                        if let Some(entry) = self.state.pause_interrupts.get_mut(board) {
                            entry.threads.insert(session_id.clone());
                            pause_state_dirty = true;
                        }
                        let mut handle =
                            RunHandle::new(host_kind, &session_id).with_agent_id(agent_id.clone());
                        if let Some(wt) = info.worktree {
                            handle = handle.with_workdir(wt);
                        }
                        // Trail Rule ("Record before you act"): persist records BEFORE invoking
                        // `InteractiveHost::interrupt`.
                        if let Err(err) = crate::runner::record_cancel_trail(
                            &self.ctx.home,
                            now,
                            host_kind,
                            &handle,
                            &reason,
                            "board_paused_interrupt",
                            true,
                        ) {
                            tracing::warn!(
                                "recording runner cancel trail for paused session {session_id}: {err:#}"
                            );
                        }
                        self.record_drop(
                            "board_paused_interrupt_thread",
                            Some(board),
                            None,
                            Some(&agent_id),
                            &reason,
                            serde_json::json!({
                                "thread_id": session_id,
                                "paused_at": effective_paused_at,
                            }),
                            now,
                        );
                        let interrupted_ok = match tokio::time::timeout(
                            WAKE_SEND_TIMEOUT,
                            host.interrupt(&session_id),
                        )
                        .await
                        {
                            Ok(Ok(())) => {
                                tracing::info!(
                                    "interrupted held {host_kind} session {session_id} because board {board} paused"
                                );
                                true
                            }
                            Ok(Err(err)) => {
                                tracing::warn!(
                                    "interrupting held {host_kind} session {session_id} on paused board {board}: {err:#}"
                                );
                                false
                            }
                            Err(_) => {
                                tracing::warn!(
                                    "interrupting held {host_kind} session {session_id} on paused board {board} \
                                     timed out after {}s",
                                    WAKE_SEND_TIMEOUT.as_secs()
                                );
                                false
                            }
                        };
                        if interrupted_ok {
                            if let Some(entry) = self.state.pause_interrupts.get_mut(board) {
                                entry.stopped_threads.insert(
                                    agent_id.clone(),
                                    StoppedThread {
                                        stopped_at: now,
                                        cause: reason.clone(),
                                        closing_step_ran: false,
                                    },
                                );
                                pause_state_dirty = true;
                            }
                            let link = tokio::time::timeout(
                                self.timing.thread_check,
                                host.session_link(&session_id),
                            )
                            .await
                            .ok()
                            .and_then(std::result::Result::ok)
                            .flatten();
                            self.record_agent_stop_on_server(
                                &agent_id,
                                AgentState::Idle,
                                board,
                                &reason,
                                link,
                                now,
                            )
                            .await;
                        }
                        host.invalidate_running_cache();
                    }
                }
            }
        }

        if pause_state_dirty {
            let _ = self
                .db
                .save_kv_json("pause_interrupts", &self.state.pause_interrupts, now);
        }
    }

    /// Whether `agent` is directly in `held_roots` or delegated from an ancestor in
    /// `held_roots` (via `parent_agent`, legacy `native_ids["t3_parent"]`, or local
    /// `launched-threads/` state), matching the server's `HELD_BY` delegation walk.
    pub(super) async fn is_agent_held_by_roots(
        &self,
        agent: &Agent,
        held_roots: &BTreeSet<AgentId>,
        by_id: &BTreeMap<AgentId, Agent>,
    ) -> bool {
        if held_roots.contains(&agent.id) {
            return true;
        }
        const MAX_DELEGATION_HOPS: usize = 8;
        let mut visited: BTreeSet<AgentId> = BTreeSet::from([agent.id.clone()]);
        let mut cur = agent.clone();
        for _ in 0..MAX_DELEGATION_HOPS {
            let parent_id = cur.effective_parent_agent().or_else(|| {
                state::load_launched_thread(&self.ctx.home, cur.id.native()).and_then(|l| {
                    l.parent_agent.or_else(|| {
                        (cur.id.source() == AgentSource::T3)
                            .then(|| format!("t3:{}", l.parent).parse::<AgentId>().ok())
                            .flatten()
                    })
                })
            });
            let Some(parent_id) = parent_id else {
                break;
            };
            if !visited.insert(parent_id.clone()) {
                break;
            }
            if held_roots.contains(&parent_id) {
                return true;
            }
            if let Some(next) = by_id.get(&parent_id) {
                cur = next.clone();
            } else if let Ok(next) = self.client().agent_info(&parent_id).await {
                cur = next;
            } else {
                break;
            }
        }
        false
    }
}
