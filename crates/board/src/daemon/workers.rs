//! Legacy board-lease dispatch, worker lifecycle tracking, and ready-task ordering.

use super::*;

/// Outcome of re-reading a task right before starting a worker.
pub(super) enum WorkerRecheck {
    Ready(Box<board_proto::TaskDetail>),
    /// Another agent moved the task to `doing` after `next_tasks` listed it; it now occupies
    /// a `parallel_tasks` slot on the board.
    InProgress(Box<Task>),
    Skipped,
}

/// Whether `task` is still eligible for a newly started worker: open, ready, `auto`, no live
/// owner, not a pending proposal, and not a feedback item.
pub(super) fn worker_eligible(task: &Task) -> bool {
    task.status == TaskStatus::Open
        && task.ready
        && task.auto
        && (task.owner.is_none() || task.owner_stale)
        && !is_proposal(task)
        && task.feedback.is_none()
}

pub(super) fn task_status_str(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Open => "open",
        TaskStatus::Doing => "doing",
        TaskStatus::Blocked => "blocked",
        TaskStatus::Review => "review",
        TaskStatus::Done => "done",
        TaskStatus::Dropped => "dropped",
    }
}

pub(super) fn worker_ineligible_cause(task: &Task) -> String {
    let mut reasons = Vec::new();
    if task.status != TaskStatus::Open {
        reasons.push(format!("status={}", task_status_str(task.status)));
    }
    if !task.ready {
        reasons.push("ready=false".to_owned());
    }
    if !task.auto {
        reasons.push("auto=false".to_owned());
    }
    if let Some(owner) = &task.owner
        && !task.owner_stale
    {
        reasons.push(format!("owner={owner}"));
    }
    if is_proposal(task) {
        reasons.push("proposal=true".to_owned());
    }
    if task.feedback.is_some() {
        reasons.push("feedback=true".to_owned());
    }
    format!(
        "task {} stopped being ready before worker start ({})",
        task.id,
        reasons.join(", ")
    )
}

pub(super) fn worker_ineligible_subject(task: &Task, run_id: Option<&RunId>) -> serde_json::Value {
    serde_json::json!({
        "run_id": run_id,
        "task": task.id,
        "status": task.status,
        "ready": task.ready,
        "auto": task.auto,
        "owner": task.owner,
        "owner_stale": task.owner_stale,
        "proposal": is_proposal(task),
        "has_feedback": task.feedback.is_some(),
    })
}

/// A pending proposal, which a triage judge reviews before it becomes work.
pub(super) fn is_proposal(task: &board_proto::Task) -> bool {
    task.is_pending_proposal()
}

/// The order ready tasks start in: expedited tasks first, then the highest priority,
/// inside it the ranked tasks by rank, then the rest, oldest first.
pub(crate) fn start_order(
    task: &Task,
) -> (bool, board_proto::Priority, bool, Option<u32>, Timestamp) {
    (
        !task.expedited,
        task.priority,
        task.rank.is_none(),
        task.rank,
        task.created_at,
    )
}

impl Daemon {
    /// Delays the next worker start on `board` after one failed at `failed_at`: doubled after each failure, reset when its hosting settings change.
    pub(super) fn note_failure(&mut self, board: &Board, failed_at: Timestamp) {
        let config = HostingConfig::of(board);
        let last = self
            .failures
            .get(&board.slug)
            .filter(|last| last.config == config)
            .map(|last| last.delay);
        let delay = next_delay(last, START_RETRY_FIRST, START_RETRY_MAX);
        let failure = StartFailure {
            config,
            delay,
            retry_at: failed_at + delay,
        };
        self.failures.insert(board.slug.clone(), failure);
    }

    pub(super) async fn claim(&self, slug: &BoardSlug, agent: Option<&AgentId>) -> Result<Board> {
        let client = self.client().with_agent(agent.cloned());
        client
            .claim_coordinator(
                slug,
                &ClaimCoordinator {
                    device: self.ctx.device.clone(),
                    agent: agent.cloned(),
                },
            )
            .await
    }

    /// Releases the coordinator lease, logging a failure: the lease expires on its own.
    pub(super) async fn release(&mut self, slug: &BoardSlug) {
        match self.client().release_coordinator(slug).await {
            Ok(board) => {
                self.boards.insert(slug.clone(), board);
            }
            Err(err) => tracing::warn!("releasing the coordinator lease of {slug}: {err:#}"),
        }
    }

    /// This device's dispatch agent, which holds the lease of the daemon-dispatch boards it
    /// runs.
    pub(super) fn dispatch_agent(&self) -> AgentId {
        AgentId::dispatch(&self.ctx.device)
    }

    /// Whether `slug` is a board this device runs when it holds the lease.
    pub(super) fn dispatches_here(&self, slug: &BoardSlug) -> bool {
        self.boards.get(slug).is_some_and(|b| self.is_home(b))
    }

    /// Whether this device dispatches `slug` now: it runs the board, and no other device
    /// holds the board's lease. Steps owed elsewhere would never be done.
    pub(super) fn dispatching(&self, slug: &BoardSlug) -> bool {
        self.dispatches_here(slug)
            && self.boards.get(slug).is_some_and(|b| {
                b.coordinator
                    .as_ref()
                    .is_none_or(|c| *c == self.dispatch_agent())
            })
    }

    /// The verdict judges that run now on the boards off autopilot, all of them together.
    pub(super) fn home_verdict_runs(&self) -> usize {
        let judges = self.state.judges.iter();
        let judges = judges.filter(|r| r.kind == board_proto::JudgeKind::Verdict);
        judges
            .filter(|r| {
                let board = self.boards.get(&r.board);
                board.is_some_and(|b| self.judges_proposals(b))
            })
            .count()
    }

    /// Follows and starts the verdict judges of a home board that is not on autopilot.
    /// The server gives no lease there, so the dispatch agent registers them without one.
    pub(super) async fn judge_proposals(&mut self, board: &Board, now: Timestamp) -> Result<()> {
        let agent = self.dispatch_agent();
        // Before the agent is registered: a device that cannot host the judge's thread
        // asks the server for nothing.
        match self.check_host_project(board) {
            Ok(_) => self.clear_board_missing_project_hold(&board.slug),
            Err(missing) => {
                self.set_board_warning(
                    &board.slug,
                    "missing_project",
                    missing.detail().to_owned(),
                    Some("state/device-holds.jsonl"),
                    now,
                );
                anyhow::bail!("{}", missing.detail());
            }
        }
        if !self.dispatch_registered {
            self.register_dispatch(&agent).await?;
            self.dispatch_registered = true;
        }
        let judged = self
            .judge_and_close(board, &agent, judges::Judging::Verdicts, 0, now)
            .await;
        if judged.is_err() {
            // The server may have lost the agent: registered again on the next try.
            self.dispatch_registered = false;
        }
        judged
    }

    /// Runs a home board: holds its coordinator lease as this
    /// device's dispatch agent, does the steps it owes for agents no device can wake, follows
    /// the workers it started there, and starts workers for the next ready tasks while slots
    /// are free, the board's usage allows new work and no failed start waits for its retry
    /// (`docs/DESIGN.md`, "Daemon dispatch", Slots).
    pub(super) async fn dispatch(&mut self, board: &Board, now: Timestamp) -> Result<()> {
        let slug = &board.slug;
        let agent = self.dispatch_agent();
        // A device that cannot start workers leaves the lease to a home device that can,
        // recording the hold once per spell per the Trail Rule (`agent-board-594`).
        let (repo_key, project) = match self.check_host_project(board) {
            Ok(pair) => {
                self.clear_board_missing_project_hold(slug);
                pair
            }
            Err(missing) => {
                self.record_board_missing_project_hold(board, &missing, now);
                if board.coordinator.as_ref() == Some(&agent) {
                    self.release(slug).await;
                }
                self.dispatch_renewed.remove(slug);
                anyhow::bail!("{}", missing.detail());
            }
        };
        let repo_keys = repo_keys_for_run(repo_key.as_deref(), board, None);
        if let Some(until) = self
            .tcc_repo_backoffs
            .active_for(&repo_keys, &project, now)
            .map(|e| e.until)
        {
            if board.coordinator.as_ref() == Some(&agent) {
                self.release(slug).await;
            }
            self.dispatch_renewed.remove(slug);
            anyhow::bail!(
                "project folder {} of board {} is backed off on {} until {} after macOS TCC privacy refusal",
                project.display(),
                slug,
                self.ctx.device,
                until.to_rfc3339()
            );
        }
        if !self.hold_dispatch_lease(board, &agent, now).await? {
            return Ok(());
        }
        let _ = self.pay_owed(slug, &agent, now).await;
        self.drain_pending_empty_worktrees(now).await;
        let followed = self.follow_workers(board, &agent, now).await;
        // A task in `doing` that no worker of this daemon follows also takes a slot: one
        // the user's own thread started, a worker another device started
        // before the lease moved here, or one that claimed after its claim wait.
        let doing = self
            .client()
            .tasks(&TaskQuery {
                board: Some(slug.clone()),
                status: Some(TaskStatus::Doing),
                limit: Some(DOING_READ),
                ..TaskQuery::default()
            })
            .await
            .context("listing the tasks in doing");
        let doing = match doing {
            Ok(doing) => doing,
            Err(err) => {
                self.save()?;
                return Err(err);
            }
        };
        let opened = if self.scan_away_doing(slug, &agent, &doing, now).await {
            self.pay_owed(slug, &agent, now).await
        } else {
            BTreeSet::new()
        };
        let mut in_progress: BTreeMap<TaskId, InProgress> = doing
            .into_iter()
            .filter(|t| t.status == TaskStatus::Doing && !opened.contains(&t.id))
            .map(|t| {
                let since = t.updated_at;
                (
                    t.id.clone(),
                    InProgress {
                        task: Some(t),
                        since,
                    },
                )
            })
            .collect();
        // A held task that someone else started is held no longer.
        for task in in_progress.keys() {
            self.hold_ended("worker", task.as_str());
            self.state.hold_notes.remove(task);
        }
        let mut left = Vec::new();
        for (task, followed) in followed {
            if opened.contains(&task) {
                continue;
            }
            match followed {
                Followed::Holds {
                    task: current,
                    since,
                } => {
                    let entry = in_progress
                        .entry(task)
                        .or_insert(InProgress { task: None, since });
                    entry.since = since;
                    if let Some(current) = current {
                        entry.task = Some(*current);
                    }
                }
                Followed::Left => left.push(task),
                Followed::Unclaimed | Followed::Freed => {}
            }
        }
        // A worker that gave its task back while other tasks were in `doing` or `review`
        // stopped on a lease overlap, by its brief (tasks in `review` keep their file
        // leases): that task waits until one of them leaves `doing` and `review`. With
        // nothing else in `doing` or `review` it stopped for another reason, and waits out
        // the retry.
        let needs_review =
            !left.is_empty() || self.state.worker_skips.keys().any(|t| t.board() == *slug);
        let in_review: BTreeSet<TaskId> = if needs_review {
            match self
                .client()
                .tasks(&TaskQuery {
                    board: Some(slug.clone()),
                    status: Some(TaskStatus::Review),
                    limit: Some(board_proto::TASKS_LIMIT_MAX),
                    ..TaskQuery::default()
                })
                .await
                .context("listing the tasks in review")
            {
                Ok(tasks) => tasks
                    .into_iter()
                    .filter(|t| t.status == TaskStatus::Review && !opened.contains(&t.id))
                    .map(|t| t.id)
                    .collect(),
                Err(err) => {
                    self.save_at(now)?;
                    return Err(err);
                }
            }
        } else {
            BTreeSet::new()
        };
        for task in left {
            let others: BTreeSet<TaskId> = in_progress
                .keys()
                .chain(in_review.iter())
                .filter(|t| **t != task)
                .cloned()
                .collect();
            if others.is_empty() {
                let retry_at = now + WORKER_RETRY;
                tracing::warn!(
                    "the worker of {task} left it open; no new worker for it before {retry_at}"
                );
                self.record_drop(
                    "worker_give_back",
                    Some(slug),
                    Some(&task),
                    None,
                    &format!(
                        "worker left task open with no other tasks in doing or review; waiting {}s until {retry_at}",
                        WORKER_RETRY.num_seconds()
                    ),
                    serde_json::json!({ "task": task, "retry_at": retry_at }),
                    now,
                );
                self.state.worker_retry.insert(task, retry_at);
            } else {
                let names: Vec<&str> = others.iter().map(|t| t.as_str()).collect();
                tracing::info!(
                    "the worker of {task} left it open beside {}; it starts again once one of them leaves doing/review",
                    names.join(", ")
                );
                self.record_drop(
                    "worker_give_back",
                    Some(slug),
                    Some(&task),
                    None,
                    &format!(
                        "worker left task open beside {} other task(s) in doing or review; waiting until one leaves doing/review",
                        others.len()
                    ),
                    serde_json::json!({ "task": task, "waiting_on": others }),
                    now,
                );
                self.state.worker_skips.insert(task, others);
            }
        }
        self.state.worker_skips.retain(|task, others| {
            task.board() != *slug
                || others
                    .iter()
                    .all(|t| in_progress.contains_key(t) || in_review.contains(t))
        });
        self.state
            .idle_notices
            .retain(|task, _| task.board() != *slug || in_progress.contains_key(task));
        self.save_at(now)?;
        // A failure here leaves the workers their turn.
        if let Err(err) = self
            .judge_and_close(board, &agent, judges::Judging::All, in_progress.len(), now)
            .await
        {
            tracing::warn!("the judges and reviewed tasks of {slug}: {err:#}");
        }
        self.save_at(now)?;
        // The board asks again below if it still wants one of the device's slots.
        let mut waited = self.worker_turns.take(slug);
        let mut slots = self.pace_limit_for(board, now) as usize;
        let soft_pace_expedited_only =
            self.usage_holds(slug, now) && !self.usage_holds_hard(slug, now);
        if self.usage_holds_hard(slug, now) {
            let hold_key = format!("usage_hold worker {slug}");
            if !self.state.holds.contains_key(&hold_key) {
                self.record_drop(
                    "usage_hold",
                    Some(slug),
                    None,
                    Some(&agent),
                    &format!(
                        "usage holds worker dispatch on {slug} (usage_stop_at={}, pace_limit={slots})",
                        board.usage_stop_at
                    ),
                    serde_json::json!({
                        "kind": "worker",
                        "board": slug,
                        "usage_stop_at": board.usage_stop_at,
                        "pace_limit": slots,
                    }),
                    now,
                );
                self.state.holds.insert(hold_key, now);
            }
            return Ok(());
        }
        if soft_pace_expedited_only {
            slots = board.parallel_tasks.min(1) as usize;
        } else {
            self.hold_ended("usage_hold", &format!("worker {slug}"));
        }
        if in_progress.len() >= slots {
            return Ok(());
        }
        if let Some(failure) = self.failures.get(slug)
            && failure.config == HostingConfig::of(board)
            && now < failure.retry_at
        {
            return Ok(());
        }
        if !in_progress.is_empty() && !self.may_start_beside(slug, &in_progress, now).await? {
            return Ok(());
        }
        let mut next = self.next_tasks(slug, now).await?;
        if soft_pace_expedited_only {
            next.retain(|t| t.expedited);
            if next.is_empty() {
                let hold_key = format!("usage_hold worker {slug}");
                if !self.state.holds.contains_key(&hold_key) {
                    self.record_drop(
                        "usage_hold",
                        Some(slug),
                        None,
                        Some(&agent),
                        &format!(
                            "usage holds worker dispatch on {slug} (usage_stop_at={}, pace_limit=0)",
                            board.usage_stop_at
                        ),
                        serde_json::json!({
                            "kind": "worker",
                            "board": slug,
                            "usage_stop_at": board.usage_stop_at,
                            "pace_limit": 0,
                        }),
                        now,
                    );
                    self.state.holds.insert(hold_key, now);
                }
                return Ok(());
            }
        }
        for task in next {
            if in_progress.len() >= slots {
                break;
            }
            if !independent(&task, &in_progress) {
                continue;
            }
            // The device's limit holds across boards, and the board that waited longest
            // for a slot gets the next one.
            self.read_running().await;
            self.sync_resource_ledger(now);
            let daemon_limit = self.daemon_run_limit();
            let flat_limit = device::worker_limit(daemon_limit);
            let needed_units = device::cost_units_for_task(&task);
            let weighted_mode = self.ctx.config.weight_units.is_some();
            let weighted_held = self.weighted_full_at(needed_units, now);
            let flat_held =
                !weighted_mode && (self.worker_runs() >= flat_limit || self.runs() >= daemon_limit);
            if self.load_unknown().is_some()
                || flat_held
                || weighted_held
                || self.worker_turns.another_first(slug, waited)
            {
                let use_weighted = weighted_mode || (!flat_held && weighted_held);
                let (limit, load) = if use_weighted {
                    self.weighted_load_at(needed_units, now)
                } else {
                    (flat_limit, self.load())
                };
                let memory_capped = use_weighted
                    && self.load_unknown().is_none()
                    && self.memory_limits_units(needed_units, now);
                if self.worker_turns.wait(slug, waited, now) {
                    if memory_capped {
                        tracing::info!(
                            "{slug}: {} waits for memory-gate headroom (limit {limit} worker slots of this device); {load}",
                            task.id
                        );
                    } else {
                        tracing::info!(
                            "{slug}: {} waits for one of the {limit} worker slots of this device; {load}",
                            task.id
                        );
                    }
                }
                // Each task the limit holds gets its record, not only the one that
                // started the board's wait.
                self.record_hold("worker", slug, task.id.as_str(), limit, &load, now);
                self.note_held(&task.id, &agent, limit, &load, now).await;
                break;
            }
            let detail = match self
                .recheck_worker_task(&task.id, slug, &agent, now)
                .await?
            {
                WorkerRecheck::Ready(fresh) => *fresh,
                WorkerRecheck::InProgress(current) => {
                    self.state.hold_notes.remove(&current.id);
                    self.hold_ended("worker", current.id.as_str());
                    let since = current.updated_at;
                    in_progress.insert(
                        current.id.clone(),
                        InProgress {
                            task: Some(*current),
                            since,
                        },
                    );
                    continue;
                }
                WorkerRecheck::Skipped => {
                    self.state.hold_notes.remove(&task.id);
                    self.hold_ended("worker", task.id.as_str());
                    continue;
                }
            };
            let task = detail.task.clone();
            let fresh_units = device::cost_units_for_task(&task);
            if fresh_units > needed_units && self.weighted_full_at(fresh_units, now) {
                let (limit, load) = self.weighted_load_at(fresh_units, now);
                let memory_capped = self.memory_limits_units(fresh_units, now);
                if self.worker_turns.wait(slug, waited, now) {
                    if memory_capped {
                        tracing::info!(
                            "{slug}: {} waits for memory-gate headroom (limit {limit} worker slots of this device); {load}",
                            task.id
                        );
                    } else {
                        tracing::info!(
                            "{slug}: {} waits for one of the {limit} worker slots of this device; {load}",
                            task.id
                        );
                    }
                }
                self.record_hold("worker", slug, task.id.as_str(), limit, &load, now);
                self.note_held(&task.id, &agent, limit, &load, now).await;
                break;
            }
            self.state.hold_notes.remove(&task.id);
            self.hold_ended("worker", task.id.as_str());
            if let Err(err) = self.start_worker(board, &detail, &agent, now).await {
                self.note_failure(board, now);
                // One task that cannot start does not hold up the others. A start that
                // recorded its worker gets this when that worker is found to have no thread.
                if !self.state.workers.contains_key(&task.id) {
                    self.state
                        .worker_retry
                        .insert(task.id.clone(), now + WORKER_RETRY);
                }
                return Err(err.context(format!("starting a worker for {}", task.id)));
            }
            self.failures.remove(slug);
            // Served: a further task of this board waits behind the boards that asked.
            waited = None;
            in_progress.insert(
                task.id.clone(),
                InProgress {
                    task: Some(task),
                    since: now,
                },
            );
        }
        Ok(())
    }

    /// Whether a further worker may start on `slug` beside the tasks in progress: each of
    /// them could be read, and no agent of the board stopped on a usage limit since the
    /// first of them started that still holds at `now`. A stop no longer holds once the
    /// agent runs again or its reset has passed, or when a fresh usage reading taken after
    /// it shows no full window of the account: then the limit was not the account's, such
    /// as one model's limit, and does not stop the workers.
    pub(super) async fn may_start_beside(
        &self,
        slug: &BoardSlug,
        in_progress: &BTreeMap<TaskId, InProgress>,
        now: Timestamp,
    ) -> Result<bool> {
        if in_progress.values().any(|p| p.task.is_none()) {
            return Ok(false);
        }
        let Some(first) = in_progress.values().map(|p| p.since).min() else {
            return Ok(true);
        };
        let account_not_full_since = self
            .usage
            .as_ref()
            // A window at 100 percent without a reset time counts as full, and a reading
            // without windows says nothing.
            .filter(|u| u.fresh(now) && u.windows().next().is_some() && u.over(100, now).is_none())
            .map(|u| u.read_at);
        for (agent, at) in &self.state.usage_stops {
            if *at < first || account_not_full_since.is_some_and(|read| read > *at) {
                continue;
            }
            let holds = match self.client().agent_info(agent).await {
                // The server keeps an ended agent's `paused_until` only while its reset is
                // ahead; a paused agent without one waits for a reset nobody knows.
                Ok(info) => {
                    info.boards.contains(slug)
                        && match info.state {
                            AgentState::Paused => info.paused_until.is_none_or(|until| until > now),
                            AgentState::Ended => info.paused_until.is_some_and(|until| until > now),
                            AgentState::Running | AgentState::Idle => false,
                        }
                }
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => false,
                Err(err) => return Err(err.context("reading an agent that stopped on usage")),
            };
            if holds {
                tracing::info!(
                    "{agent} stopped on a usage limit at {at}, after the tasks in progress on {slug} started; no further worker starts beside them"
                );
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Claims or renews the lease of `board` as `agent`, every [`RENEW_EVERY`]; false when
    /// another device holds it.
    pub(super) async fn hold_dispatch_lease(
        &mut self,
        board: &Board,
        agent: &AgentId,
        now: Timestamp,
    ) -> Result<bool> {
        let slug = &board.slug;
        let named = board.coordinator.as_ref() == Some(agent);
        // A clock set back renews at once.
        if named
            && self
                .dispatch_renewed
                .get(slug)
                .is_some_and(|at| (TimeDelta::zero()..RENEW_EVERY).contains(&(now - *at)))
        {
            return Ok(true);
        }
        if !self.dispatch_registered {
            self.register_dispatch(agent).await?;
            self.dispatch_registered = true;
        }
        match self.claim(slug, Some(agent)).await {
            Ok(updated) => {
                if !named {
                    tracing::info!("{agent} dispatches {slug}");
                }
                self.hold_ended("claim_refused", slug.as_str());
                self.boards.insert(slug.clone(), updated);
                self.dispatch_renewed.insert(slug.clone(), now);
                Ok(true)
            }
            Err(err) if error_code(&err) == Some(ErrorCode::ClaimRefused) => {
                self.dispatch_renewed.remove(slug);
                let hold_key = format!("claim_refused {slug}");
                if !self.state.holds.contains_key(&hold_key) {
                    self.record_drop(
                        "claim_refused",
                        Some(slug),
                        None,
                        Some(agent),
                        &format!("coordinator claim refused for {slug}: {err:#}"),
                        serde_json::json!({
                            "board": slug,
                            "coordinator": board.coordinator,
                        }),
                        now,
                    );
                    self.state.holds.insert(hold_key, now);
                }
                Ok(false)
            }
            Err(err) => {
                // The server may have lost the agent: registered again on the next try.
                self.dispatch_registered = false;
                Err(err)
            }
        }
    }

    pub(super) fn dispatch_runtime(&self) -> Runtime {
        Self::runtime_for_config(&self.ctx.config)
    }

    /// Maps configured provider/runner settings (`[thread_model]`, `[judge_model]`,
    /// `[judge_models]`, and `[acp_runner]`, aligned with [`Config::usage_provider`] and
    /// [`Config::quota_bucket`]) to the [`Runtime`] reported by `dispatch:<device>`, falling
    /// back to neutral non-LLM [`Runtime::Script`] when no LLM provider is configured.
    pub(super) fn runtime_for_config(cfg: &crate::config::Config) -> Runtime {
        if let Some(p) = cfg.usage_provider() {
            let lower = p.to_ascii_lowercase();
            if lower.contains("antigravity") || lower.contains("gemini") {
                return Runtime::Antigravity;
            }
            if lower.contains("codex") || lower.contains("openai") {
                return Runtime::Codex;
            }
            if lower.contains("opencode") {
                return Runtime::Opencode;
            }
            if lower.contains("claude") || lower.contains("anthropic") {
                return Runtime::Claude;
            }
        }
        if let Some(acp) = &cfg.acp_runner
            && acp.resolved_bin().is_some()
        {
            let hint = acp
                .model
                .as_deref()
                .unwrap_or_default()
                .to_ascii_lowercase();
            if hint.contains("claude") || hint.contains("anthropic") {
                return Runtime::Claude;
            }
            if hint.contains("codex") || hint.contains("openai") || hint.contains("gpt") {
                return Runtime::Codex;
            }
            if hint.contains("opencode") {
                return Runtime::Opencode;
            }
            return Runtime::Antigravity;
        }
        Runtime::Script
    }

    pub(super) async fn register_dispatch(&self, agent: &AgentId) -> Result<()> {
        self.client()
            .with_agent(Some(agent.clone()))
            .register(&RegisterAgent {
                id: agent.clone(),
                // The runtime of the threads this dispatcher starts.
                runtime: self.dispatch_runtime(),
                device: self.ctx.device.clone(),
                role: AgentRole::Coordinator,
                title: Some(format!("dispatcher on {}", self.ctx.device)),
                repo: None,
                branch: None,
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,

                parent_agent: None,
                wakeable: None,
            })
            .await?;
        Ok(())
    }

    /// Updates the workers started on `board` from their tasks, and returns what became of
    /// each. One that cannot be read holds its slot until it can.
    pub(super) async fn follow_workers(
        &mut self,
        board: &Board,
        agent: &AgentId,
        now: Timestamp,
    ) -> Vec<(TaskId, Followed)> {
        let tasks: Vec<TaskId> = self
            .state
            .workers
            .iter()
            .filter(|(task, _)| task.board() == board.slug)
            .map(|(task, _)| task.clone())
            .collect();
        let mut followed = Vec::new();
        for task in tasks {
            let Some(mut worker) = self.state.workers.get(&task).cloned() else {
                continue;
            };
            let outcome = match self
                .follow_worker(board, &task, &mut worker, agent, now)
                .await
            {
                Ok(outcome) => outcome,
                Err(err) => {
                    tracing::warn!("worker of {task}: {err:#}");
                    Followed::Holds {
                        task: None,
                        since: worker.started_at,
                    }
                }
            };
            if matches!(outcome, Followed::Holds { .. }) {
                self.state.workers.insert(task.clone(), worker);
            } else {
                self.state.workers.remove(&task);
                if let Some(run_id) = worker.run_id.as_deref() {
                    let _ =
                        self.db
                            .update_local_run_state(run_id, LocalRunState::Finished, None, now);
                } else {
                    let _ = self.db.finish_local_runs_for_task(
                        "worker",
                        &task,
                        LocalRunState::Finished,
                        now,
                    );
                }
                self.sync_resource_ledger(now);
                if matches!(outcome, Followed::Left | Followed::Unclaimed)
                    && let Some(branch) = worker.branch.clone()
                    && let Ok((repo_key, project)) = match worker.project.clone() {
                        Some(project) => Ok((worker.repo.clone(), project)),
                        None => self.host_project(board),
                    }
                {
                    let base = self
                        .ctx
                        .config
                        .base_branch(&board.slug, repo_key.as_deref())
                        .map(ToOwned::to_owned);
                    let entry = PendingEmptyWorktreeCleanup {
                        board: board.slug.clone(),
                        task: task.clone(),
                        project,
                        branch,
                        base,
                        worktree_id: worker.worktree_id.clone(),
                        worktree_path: worker.worktree_path.clone(),
                        thread: worker.thread.clone(),
                        runner: worker.runner.clone(),
                        kept_noted: false,
                        queued_at: now,
                    };
                    self.cleanup_or_defer_empty_worker_worktree(entry, Some(agent), now)
                        .await;
                } else if let Some(wt_id) = worker.worktree_id.as_deref() {
                    let source_run_id = worker.run_id.as_deref().unwrap_or(wt_id);
                    self.stash_build_cache_before_cleanup(
                        wt_id,
                        std::slice::from_ref(&task),
                        "worker",
                        source_run_id,
                        now,
                    )
                    .await;
                    self.cleanup_worktree(wt_id, now).await;
                }
            }
            followed.push((task, outcome));
        }
        followed
    }

    /// Whether `worker` still holds a slot: it has the task in `doing`, or may still claim
    /// it. A start that did not record its thread looks for it first, and a thread not
    /// noted on the task yet is noted. A worker that ends without claiming the task holds
    /// it from another worker for [`WORKER_RETRY`]; one that gives it back to `open` after
    /// claiming it is [`Followed::Left`].
    pub(super) async fn follow_worker(
        &mut self,
        board: &Board,
        task: &TaskId,
        worker: &mut Worker,
        agent: &AgentId,
        now: Timestamp,
    ) -> Result<Followed> {
        let thread = match worker.thread.clone() {
            Some(thread) => thread,
            None => match self.find_worker_thread(board, task, worker).await? {
                Some(thread) => {
                    worker.thread = Some(thread.clone());
                    if let Some(run_id) = worker.run_id.as_deref() {
                        let _ = self.db.update_local_run_state(
                            run_id,
                            LocalRunState::Running,
                            Some(&thread),
                            now,
                        );
                    }
                    thread
                }
                None => {
                    self.state
                        .worker_retry
                        .insert(task.clone(), now + WORKER_RETRY);
                    return Ok(Followed::Unclaimed);
                }
            },
        };
        if !worker.noted {
            match self.note_worker(task, &thread, worker, agent).await {
                Ok(()) => worker.noted = true,
                Err(err) => tracing::warn!("noting worker thread {thread} on {task}: {err:#}"),
            }
        }
        let current = match self.client().task(task).await {
            Ok(detail) => detail.task,
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                return Ok(Followed::Freed);
            }
            Err(err) => return Err(err),
        };
        let holds = |current: Task| Followed::Holds {
            task: Some(Box::new(current)),
            since: worker.started_at,
        };
        let worker_agent = match &worker.agent_id {
            Some(agent_id) => agent_id.clone(),
            None => RunHandle::new(worker.runner.as_deref().unwrap_or("t3"), &thread)
                .resolve_agent_id()?,
        };
        if current.status == TaskStatus::Doing && current.owner.as_ref() == Some(&worker_agent) {
            worker.claimed = true;
            return Ok(holds(current));
        }
        let open = current.status == TaskStatus::Open && current.owner.is_none();
        if worker.claimed {
            // It parked the task, finished it, or gave it back.
            return Ok(if open {
                Followed::Left
            } else {
                Followed::Freed
            });
        }
        if !open {
            // Closed, parked, or taken by another agent before a poll observed it in `doing`.
            return Ok(Followed::Freed);
        }
        let ended = match self.client().agent_info(&worker_agent).await {
            Ok(info) => info.state == AgentState::Ended,
            // Its session has not started yet.
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => false,
            Err(err) => return Err(err),
        };
        if !ended && now - worker.started_at < WORKER_CLAIM_WAIT {
            return Ok(holds(current));
        }
        tracing::warn!(
            "worker thread {thread} did not claim {task}; no new worker for it before {}",
            now + WORKER_RETRY
        );
        self.state
            .worker_retry
            .insert(task.clone(), now + WORKER_RETRY);
        Ok(Followed::Unclaimed)
    }

    /// The thread of a worker start that did not record it (the daemon was killed, or `t3`
    /// failed or timed out): the newest thread with its title created since, briefed when its
    /// message never reached it; `None` when there is none, or it cannot be briefed.
    pub(super) async fn find_worker_thread(
        &self,
        board: &Board,
        task: &TaskId,
        worker: &Worker,
    ) -> Result<Option<String>> {
        let Some(host) = self.interactive_host.as_ref() else {
            return Ok(None);
        };
        if worker.runner.as_deref().unwrap_or("t3") != host.kind() {
            return Ok(None);
        }
        let project = match worker.project.clone() {
            Some(project) => project,
            None => self.host_folder(board)?,
        };
        let found = host
            .sessions_titled(&project, &worker.title)
            .await
            .context("looking for the thread of an unfinished worker start")?
            .into_iter()
            .filter(|t| t.created_at >= worker.started_at && thread_agent(&t.id).is_ok())
            .max_by_key(|t| t.created_at);
        let Some(found) = found else {
            tracing::warn!(
                "the worker start for {task} at {} made no thread",
                worker.started_at
            );
            return Ok(None);
        };
        if !found.ran {
            let mut brief =
                crate::brief::worker_brief(&board.slug, task, crate::brief::WORKER_CLOSER);
            crate::brief::append_worker_deploy_mode_assignment(&mut brief, board.deploy_mode);
            crate::brief::append_worker_board_deploy_rules(
                &mut brief,
                self.ctx
                    .config
                    .worker_board_deploy_rules(&board.slug, &board.repos)
                    .as_deref(),
            );
            let sent = if self.runner.kind() == host.kind() {
                self.runner
                    .send(
                        &RunHandle::new(host.kind(), &found.id),
                        &SteerMessage::new(&brief),
                    )
                    .await
            } else {
                host.send(&found.id, &brief, SendMode::Queue).await
            };
            if let Err(err) = sent {
                tracing::warn!(
                    "briefing worker thread {} left by an earlier start for {task}: {err:#}; archive it in {}",
                    found.id,
                    host.kind()
                );
                return Ok(None);
            }
        }
        tracing::warn!(
            "worker of {task}: adopting thread {}, which a start at {} launched but did not record",
            found.id,
            worker.started_at
        );
        Ok(Some(found.id))
    }

    /// Notes on `task` the worker thread started for it, by its host link when available.
    pub(super) async fn note_worker(
        &self,
        task: &TaskId,
        thread: &str,
        worker: &Worker,
        agent: &AgentId,
    ) -> Result<()> {
        let runner_kind = worker.runner.as_deref().unwrap_or("t3");
        let link = if let Some(host) = self
            .interactive_host
            .as_ref()
            .filter(|h| h.kind() == runner_kind)
        {
            match host.session_link(thread).await {
                Ok(Some(link)) => link,
                Ok(None) => format!("thread {thread}"),
                Err(err) => {
                    tracing::debug!("reading the link of thread {thread}: {err:#}");
                    format!("thread {thread}")
                }
            }
        } else {
            format!("{runner_kind} run {thread}")
        };
        let branch = worker
            .branch
            .as_ref()
            .map(|b| format!(" on branch {b}"))
            .unwrap_or_default();
        let text = format!("{WORKER_NOTE_PREFIX}{branch}: {link}");
        self.client()
            .with_agent(Some(agent.clone()))
            .add_note(
                task,
                &AddNote {
                    agent: agent.clone(),
                    kind: NoteKind::Note,
                    text,
                },
            )
            .await?;
        Ok(())
    }

    /// The tasks the next workers on `slug` take, in order: the ready `auto` tasks that
    /// have no worker, no retry still to wait for and no skip, the highest priority first,
    /// inside it the ranked tasks by rank, then the rest, oldest first ([`start_order`]).
    pub(super) async fn next_tasks(&self, slug: &BoardSlug, now: Timestamp) -> Result<Vec<Task>> {
        let tasks = self
            .client()
            .tasks(&TaskQuery {
                board: Some(slug.clone()),
                ready: Some(true),
                proposal: Some(false),
                limit: Some(1000),
                ..TaskQuery::default()
            })
            .await?;
        let mut tasks: Vec<Task> = tasks
            .into_iter()
            // A feedback item goes to a triage judge, not to a worker.
            .filter(worker_eligible)
            .filter(|t| !self.state.workers.contains_key(&t.id))
            .filter(|t| !self.state.worker_skips.contains_key(&t.id))
            .filter(|t| {
                self.state
                    .worker_retry
                    .get(&t.id)
                    .is_none_or(|at| *at <= now)
            })
            .collect();
        tasks.sort_by_key(start_order);
        Ok(tasks)
    }

    /// Re-reads `task_id` right before starting a worker so a claim, close, or update after
    /// `next_tasks` does not waste a worker thread, worktree, or branch. Writes a Trail Rule
    /// record before skipping any task that is gone or no longer eligible.
    pub(super) async fn recheck_worker_task(
        &self,
        task_id: &TaskId,
        slug: &BoardSlug,
        agent: &AgentId,
        now: Timestamp,
    ) -> Result<WorkerRecheck> {
        let detail = match self.client().task(task_id).await {
            Ok(detail) => detail,
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                let cause = format!("task {task_id} not found before worker start");
                self.record_drop(
                    "worker_skipped_not_ready",
                    Some(slug),
                    Some(task_id),
                    Some(agent),
                    &cause,
                    serde_json::json!({
                        "task": task_id,
                        "error": "not_found",
                    }),
                    now,
                );
                tracing::info!("{slug}: {cause}; skipping worker start");
                return Ok(WorkerRecheck::Skipped);
            }
            Err(err) => {
                return Err(err.context(format!("re-reading {task_id} before starting a worker")));
            }
        };
        if worker_eligible(&detail.task) {
            return Ok(WorkerRecheck::Ready(Box::new(detail)));
        }
        let cause = worker_ineligible_cause(&detail.task);
        self.record_drop(
            "worker_skipped_not_ready",
            Some(slug),
            Some(task_id),
            Some(agent),
            &cause,
            worker_ineligible_subject(&detail.task, None),
            now,
        );
        tracing::info!("{slug}: {cause}; skipping worker start");
        if detail.task.status == TaskStatus::Doing {
            Ok(WorkerRecheck::InProgress(Box::new(detail.task)))
        } else {
            Ok(WorkerRecheck::Skipped)
        }
    }

    /// Starts a worker run for `task`, in a new worktree on `task/<id>` when the project
    /// folder is a repository's top, with the worker brief; records it before the start, so
    /// a start the daemon does not live to finish is found again, then notes it on the task.
    pub(super) async fn start_worker(
        &mut self,
        board: &Board,
        detail: &board_proto::TaskDetail,
        agent: &AgentId,
        now: Timestamp,
    ) -> Result<()> {
        let task = &detail.task;
        let lease_repos = board_proto::lease_repos_from_history(&detail.history);
        let (repo_key, project) = self
            .host_project_for_run_with_leases(board, Some(task), &lease_repos)
            .map_err(|missing| anyhow::anyhow!("{}", missing.detail()))?;
        let repo_keys =
            repo_keys_for_run_with_leases(repo_key.as_deref(), board, Some(task), &lease_repos);
        let base_branch = self
            .ctx
            .config
            .base_branch(&board.slug, repo_key.as_deref())
            .map(ToOwned::to_owned);
        let prepared = match self
            .prepare_worker_worktree(
                board,
                Some(detail),
                &task.id,
                None,
                &project,
                base_branch.as_deref(),
                now,
            )
            .await
            .context("preparing the worker's worktree")
        {
            Ok(prepared) => {
                if prepared.is_some() {
                    self.clear_tcc_repo_backoff(&repo_keys, &project);
                }
                prepared
            }
            Err(err) => {
                if let Some(refusal) = crate::worktree::privacy_refusal(&err) {
                    self.record_tcc_repo_backoff(
                        &board.slug,
                        Some(&task.id),
                        None,
                        &repo_keys,
                        &project,
                        &refusal.detail,
                        now,
                    );
                    // Unconditionally release: `hold_dispatch_lease` may have acquired
                    // the lease earlier in this tick without mutating `board.coordinator`.
                    self.release(&board.slug).await;
                    self.dispatch_renewed.remove(&board.slug);
                }
                return Err(err);
            }
        };
        let (worktree, prior_work) = match prepared {
            Some(p) => (Some(p.worktree), p.prior_work),
            None => (None, None),
        };
        let title = format!("{} {}", task.id, task.title);
        let mut brief = crate::brief::worker_brief_for_task_with_base(
            &board.slug,
            task,
            crate::brief::WORKER_CLOSER,
            self.runner.kind() == "t3",
            base_branch.as_deref(),
        );
        crate::brief::append_worker_deploy_mode_assignment(&mut brief, board.deploy_mode);
        crate::brief::append_worker_board_deploy_rules(
            &mut brief,
            self.ctx
                .config
                .worker_board_deploy_rules(&board.slug, &board.repos)
                .as_deref(),
        );
        if let Some(ref pw) = prior_work {
            crate::brief::append_worker_resume_assignment(
                &mut brief,
                Some(&pw.branch),
                pw.pr_url.as_deref(),
                pw.worktree_based_on_prior,
            );
            let prepacked = prepack::format_worker_context_with_prior(
                detail,
                worktree.as_ref().map(|w| w.branch.as_str()),
                repo_key.as_deref(),
                Some(pw),
            );
            brief = crate::brief::append_prepacked_context(brief, &prepacked);
        }
        let run_id = format!("worker-{}-{}", task.id, now.format("%Y%m%d-%H%M%S"));
        let cost_units = device::cost_units_for_task(task);
        let intended_branch = worktree.as_ref().map(|w| w.branch.clone());

        let preassigned_agent_id = (self.runner.kind() == "acp")
            .then(|| format!("antigravity:{run_id}").parse::<AgentId>().ok())
            .flatten();
        // Write-before-act: persist local_runs intent and worker record naming the planned
        // branch into daemon.db BEFORE creating any git worktree or spawning the runner
        // (agent-board-539).
        let mut worker = Worker {
            thread: None,
            title: title.clone(),
            branch: intended_branch.clone(),
            repo: repo_key.clone(),
            project: Some(project.clone()),
            runner: Some(self.runner.kind().to_owned()),
            agent_id: preassigned_agent_id.clone(),
            worktree_id: None,
            worktree_path: None,
            run_id: Some(run_id.clone()),
            cost_units: Some(cost_units),
            started_at: now,
            claimed: false,
            noted: false,
        };
        let mut local_run = LocalRunRecord {
            run_id: run_id.clone(),
            task_id: Some(task.id.clone()),
            board: board.slug.clone(),
            kind: "worker".to_owned(),
            runner: self.runner.kind().to_owned(),
            session_id: None,
            worktree_path: None,
            branch: intended_branch,
            cost_units,
            pid: None,
            process_identity: None,
            state: LocalRunState::Intent,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: serde_json::to_string(&worker).ok(),
        };
        self.db.upsert_local_run(&local_run)?;
        self.state.workers.insert(task.id.clone(), worker.clone());
        if let Err(err) = self.db.save_kv_json("workers", &self.state.workers, now) {
            self.state.workers.remove(&task.id);
            let _ = self
                .db
                .update_local_run_state(&run_id, LocalRunState::Failed, None, now);
            return Err(err);
        }
        self.sync_resource_ledger(now);

        let (workdir, spec_worktree) = if self.daemon_worktrees
            && let Some(spec) = &worktree
        {
            match self
                .worktrees
                .create(
                    &project,
                    repo_key.as_deref(),
                    &run_id,
                    spec,
                    crate::worktree::WorktreePurpose::Worker,
                    now,
                )
                .await
            {
                Ok(managed) => {
                    self.seed_worker_worktree_build_cache(
                        &project,
                        repo_key.as_deref(),
                        Some(&task.id),
                        &run_id,
                        &managed.path,
                        now,
                    )
                    .await;
                    worker.branch = Some(managed.branch.clone());
                    worker.worktree_id = Some(managed.id);
                    worker.worktree_path = Some(managed.path.clone());
                    local_run.branch = Some(managed.branch);
                    local_run.worktree_path = Some(managed.path.clone());
                    local_run.state = LocalRunState::Starting;
                    local_run.updated_at = now;
                    local_run.meta_json = serde_json::to_string(&worker).ok();
                    self.state.workers.insert(task.id.clone(), worker.clone());
                    let persisted = self
                        .db
                        .upsert_local_run(&local_run)
                        .and_then(|()| self.db.save_kv_json("workers", &self.state.workers, now));
                    if let Err(err) = persisted {
                        self.state.workers.remove(&task.id);
                        let _ = self.db.update_local_run_state(
                            &run_id,
                            LocalRunState::Failed,
                            None,
                            now,
                        );
                        self.sync_resource_ledger(now);
                        if let Some(wt_id) = worker.worktree_id.as_deref() {
                            self.cleanup_worktree(wt_id, now).await;
                        }
                        return Err(err);
                    }
                    (managed.path, None)
                }
                Err(err) => {
                    self.state.workers.remove(&task.id);
                    let _ =
                        self.db
                            .update_local_run_state(&run_id, LocalRunState::Failed, None, now);
                    self.sync_resource_ledger(now);
                    let _ = self.db.save_kv_json("workers", &self.state.workers, now);
                    if let Some(refusal) = crate::worktree::privacy_refusal(&err) {
                        self.record_tcc_repo_backoff(
                            &board.slug,
                            Some(&task.id),
                            None,
                            &repo_keys,
                            &project,
                            &refusal.detail,
                            now,
                        );
                        // Unconditionally release: `hold_dispatch_lease` may have acquired
                        // the lease earlier in this tick without mutating `board.coordinator`.
                        self.release(&board.slug).await;
                        self.dispatch_renewed.remove(&board.slug);
                    }
                    return Err(err.context("creating daemon-managed worker worktree"));
                }
            }
        } else {
            local_run.state = LocalRunState::Starting;
            local_run.updated_at = now;
            self.db.upsert_local_run(&local_run)?;
            (project.clone(), worktree.clone())
        };
        let mut metadata = BTreeMap::from([
            ("board".to_owned(), board.slug.to_string()),
            ("task".to_owned(), task.id.to_string()),
            ("kind".to_owned(), "worker".to_owned()),
        ]);
        if let Some(agent_id) = &preassigned_agent_id {
            metadata.insert("agent_id".to_owned(), agent_id.to_string());
        }
        let spec = RunSpec {
            run_id: run_id.clone(),
            title: worker.title.clone(),
            prompt: brief,
            model: self.ctx.config.thread_model.clone(),
            worktree: spec_worktree,
            metadata,
        };
        if let Err(err) = self.verify_run_workdir_before_spawn(
            &board.slug,
            Some(&task.id),
            None,
            "worker",
            self.runner.kind(),
            &workdir,
            worker.worktree_id.as_deref(),
            worker.branch.as_deref(),
            "pre_spawn",
            now,
        ) {
            self.state.workers.remove(&task.id);
            let _ = self
                .db
                .update_local_run_state(&run_id, LocalRunState::Failed, None, now);
            self.sync_resource_ledger(now);
            let _ = self.db.save_kv_json("workers", &self.state.workers, now);
            if let Some(wt_id) = worker.worktree_id.as_deref() {
                self.cleanup_worktree(wt_id, now).await;
            }
            return Err(err);
        }
        let handle = match self.runner.spawn(&spec, &workdir).await {
            Ok(handle) => {
                self.invalidate_interactive_running_cache();
                handle
            }
            Err(err) => {
                if let Some(wt_id) = worker.worktree_id.as_deref() {
                    self.cleanup_worktree(wt_id, now).await;
                }
                return Err(err);
            }
        };
        let thread = handle.native_id.clone();
        // A handle id that names no agent could never be followed, and would hold the slot.
        let resolved_agent = if self.runner.kind() == "t3" {
            thread_agent(&thread)
                .with_context(|| format!("t3 started thread {thread:?}; archive it in T3"))?
        } else {
            handle.resolve_agent_id()?
        };
        if handle.runner == "t3" {
            tracing::info!(
                "started worker thread {thread} for {} on {}",
                task.id,
                board.slug
            );
        } else {
            tracing::info!(
                "started worker {thread} ({}) for {} on {}",
                handle.runner,
                task.id,
                board.slug
            );
        }
        worker.thread = Some(thread.clone());
        worker.runner = Some(handle.runner.clone());
        worker.agent_id = Some(resolved_agent);
        local_run.session_id = Some(thread.clone());
        local_run.runner = handle.runner.clone();
        local_run.state = LocalRunState::Running;
        local_run.updated_at = now;
        local_run.meta_json = serde_json::to_string(&worker).ok();
        self.db.upsert_local_run(&local_run)?;
        self.state.workers.insert(task.id.clone(), worker.clone());
        self.sync_resource_ledger(now);
        self.db.save_kv_json("workers", &self.state.workers, now)?;
        if handle.runner == "t3"
            && worker.worktree_id.is_none()
            && worktree.is_some()
            && let Some(t3_wt) = self
                .seed_t3_worker_worktree(
                    &project,
                    repo_key.as_deref(),
                    Some(&task.id),
                    &run_id,
                    &handle,
                    worker.branch.as_deref(),
                    now,
                )
                .await
        {
            worker.worktree_path = Some(t3_wt.clone());
            local_run.worktree_path = Some(t3_wt);
            local_run.updated_at = now;
            local_run.meta_json = serde_json::to_string(&worker).ok();
            let _ = self.db.upsert_local_run(&local_run);
            self.state.workers.insert(task.id.clone(), worker.clone());
            let _ = self.db.save_kv_json("workers", &self.state.workers, now);
        }
        match self.note_worker(&task.id, &thread, &worker, agent).await {
            Ok(()) => {
                worker.noted = true;
                self.state.workers.insert(task.id.clone(), worker);
                let _ = self.db.save_kv_json("workers", &self.state.workers, now);
            }
            // Noted on a later reconcile.
            Err(err) => tracing::warn!("noting worker thread {thread} on {}: {err:#}", task.id),
        }
        Ok(())
    }

    /// [`host_folder`] on this device, paired with the matched repo key when any.
    pub(super) fn host_project(&self, board: &Board) -> Result<(Option<String>, PathBuf)> {
        self.check_host_project(board)
            .map_err(|missing| anyhow::anyhow!("{}", missing.detail()))
    }

    /// [`host_folder`] on this device.
    pub(super) fn host_folder(&self, board: &Board) -> Result<PathBuf> {
        self.host_project(board).map(|(_, project)| project)
    }

    /// Whether `slug` is this device's feedback board, which gets triage judges.
    pub(super) fn triages(&self, slug: &BoardSlug) -> bool {
        *slug == self.ctx.config.feedback_board()
    }
}
