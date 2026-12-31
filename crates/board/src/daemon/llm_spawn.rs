//! Claimed LLM run spawning, worker/review worktree preparation, and patch-id carryover.

use super::*;

impl Daemon {
    pub(super) async fn spawn_claimed_llm_run(
        &mut self,
        claimed: &ClaimedRun,
        local_run: &mut LocalRunRecord,
        observed_task_stamp: &mut Option<(Timestamp, i64)>,
        spawn_progress: &mut SpawnProgress,
        now: Timestamp,
    ) -> Result<ClaimedExecution> {
        let run_id = &claimed.run.id;
        let runner = self.runners.resolve(Some(&claimed.run.runner))?;
        spawn_progress.runner = Some(Arc::clone(&runner));
        let runner_kind = runner.kind().to_owned();
        if let Some(active) = self
            .runner_auth_backoffs
            .active_for(&runner_kind, now)
            .cloned()
        {
            let reason = clip_run_reason(&format!(
                "runner {runner_kind} backed off on {} until {} after authentication failure: {}",
                self.ctx.device,
                active.until.to_rfc3339(),
                active.error
            ));
            // Record before cancelling (Trail Rule).
            self.record_drop(
                "runner_auth_backoff_cancelled",
                Some(&claimed.board),
                claimed.task_id.as_ref(),
                None,
                &reason,
                serde_json::json!({
                    "run_id": run_id,
                    "kind": claimed.run.kind,
                    "runner": runner_kind,
                    "backoff_until": active.until,
                    "attempts": active.attempts,
                    "error": active.error,
                }),
                now,
            );
            tracing::info!(
                "{}: {reason}; cancelling claimed {} run {run_id}",
                claimed.board,
                run_kind_str(claimed.run.kind)
            );
            match self
                .client()
                .update_run(
                    run_id,
                    &UpdateRun {
                        state: Some(RunState::Cancelled),
                        reason: Some(reason.clone()),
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
                        "cancelling auth-backed-off runner run {run_id} on server: {err:#}; keeping local_runs row active for retry"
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
            return Ok(ClaimedExecution {
                stop_pull_tick: true,
                ..ClaimedExecution::default()
            });
        }
        let board = match self.boards.get(&claimed.board).cloned() {
            Some(board) => board,
            None => {
                let board = self.client().board(&claimed.board).await?;
                self.boards.insert(board.slug.clone(), board.clone());
                board
            }
        };
        let task_detail = match &claimed.task_id {
            Some(tid) => match self.client().task(tid).await {
                Ok(detail) => Some(detail),
                Err(err)
                    if claimed.run.kind == RunKind::Worker
                        && error_code(&err) == Some(ErrorCode::NotFound) =>
                {
                    let cause = format!("task {tid} not found before worker start");
                    self.cancel_stale_claimed_worker(
                        claimed,
                        &cause,
                        serde_json::json!({
                            "run_id": run_id,
                            "task": tid,
                            "error": "not_found",
                        }),
                        now,
                    )
                    .await;
                    return Ok(ClaimedExecution::default());
                }
                Err(err) => return Err(err),
            },
            None => None,
        };
        let current_stamp = task_detail.as_ref().map(|d| {
            (
                d.task.updated_at,
                d.notes.iter().map(|n| n.id).max().unwrap_or(0),
            )
        });
        *observed_task_stamp = current_stamp;
        // Older servers without server-side fast spawn-failure backoff re-offer the exact same
        // unchanged target inside its backoff window. Cancel the duplicate without adding another
        // Failed run and hold the kind locally until expiry or a task update.
        if claimed.run.kind != RunKind::Command
            && let Some((until, attempts)) =
                self.llm_spawn_backoffs
                    .duplicate_in_backoff(claimed, current_stamp, now)
        {
            let reason = clip_run_reason(&format!(
                "skipped duplicate {} claim during spawn-failure backoff until {} after {attempts} fast failure(s) (older server)",
                run_kind_str(claimed.run.kind),
                until.to_rfc3339()
            ));
            self.record_drop(
                "llm_spawn_backoff_cancelled",
                Some(&claimed.board),
                claimed.task_id.as_ref(),
                None,
                &reason,
                serde_json::json!({
                    "run_id": run_id,
                    "kind": claimed.run.kind,
                    "runner": claimed.run.runner,
                    "attempts": attempts,
                    "backoff_until": until,
                }),
                now,
            );
            match self
                .client()
                .update_run(
                    run_id,
                    &UpdateRun {
                        state: Some(RunState::Cancelled),
                        reason: Some(reason.clone()),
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
                        "cancelling backed-off LLM run {run_id} on server: {err:#}; keeping local_runs row active for retry"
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
            return Ok(ClaimedExecution {
                stop_pull_tick: true,
                ..ClaimedExecution::default()
            });
        }
        if claimed.run.kind == RunKind::Worker
            && let Some(detail) = task_detail.as_ref()
            && !worker_eligible(&detail.task)
        {
            let cause = worker_ineligible_cause(&detail.task);
            self.cancel_stale_claimed_worker(
                claimed,
                &cause,
                worker_ineligible_subject(&detail.task, Some(run_id)),
                now,
            )
            .await;
            return Ok(ClaimedExecution::default());
        }
        // Board-level runs (`Goal`, `Curate`) always target the board's primary repo even when
        // `Goal` carries `last_done_task` in `claimed.task_id`, matching server dispatch.
        // For task-scoped runs, honor the server-resolved `claimed.repo` when present and fall
        // back to local task/lease inference when talking to older servers.
        let is_board_scoped = matches!(claimed.run.kind, RunKind::Goal | RunKind::Curate);
        let task_for_repo = (!is_board_scoped)
            .then(|| task_detail.as_ref().map(|d| &d.task))
            .flatten();
        let lease_repos = if is_board_scoped {
            Vec::new()
        } else {
            task_detail
                .as_ref()
                .map(|d| board_proto::lease_repos_from_history(&d.history))
                .unwrap_or_default()
        };
        let explicit_repo = claimed.repo.as_deref();
        let (repo_key, project) = match self.host_project_for_run_target(
            &board,
            explicit_repo,
            task_for_repo,
            &lease_repos,
        ) {
            Ok(found) => found,
            Err(missing) => {
                let repo_keys = repo_keys_for_run_with_leases(
                    explicit_repo,
                    &board,
                    task_for_repo,
                    &lease_repos,
                );
                let (until, trail_path) = self.record_missing_project_hold(
                    &board.slug,
                    claimed,
                    &runner_kind,
                    &repo_keys,
                    &missing,
                    now,
                );
                let trail_note = if trail_path.is_some() {
                    "; trail: state/daemon-drops.jsonl"
                } else {
                    ""
                };
                let reason = clip_run_reason(&format!(
                    "{} (holding on {} until {}{trail_note})",
                    missing.detail(),
                    self.ctx.device,
                    until.to_rfc3339()
                ));
                tracing::info!(
                    "{}: {reason}; cancelling claimed {} run {run_id}",
                    claimed.board,
                    run_kind_str(claimed.run.kind)
                );
                self.cancel_claimed_run(claimed, &reason, now).await;
                return Ok(ClaimedExecution {
                    stop_pull_tick: true,
                    missing_project_held: true,
                    ..ClaimedExecution::default()
                });
            }
        };
        let repo_keys = repo_keys_for_run_with_leases(
            repo_key.as_deref().or(explicit_repo),
            &board,
            task_for_repo,
            &lease_repos,
        );
        self.missing_project_backoffs
            .clear_for(&board.slug, &repo_keys, &project);
        self.clear_board_missing_project_hold(&board.slug);
        if let Some(active) = self
            .tcc_repo_backoffs
            .active_for(&repo_keys, &project, now)
            .cloned()
        {
            let reason = clip_run_reason(&format!(
                "repo backed off on {} until {} after macOS TCC privacy refusal on {}: {}",
                self.ctx.device,
                active.until.to_rfc3339(),
                active.project.display(),
                active.error
            ));
            // Record before cancelling (Trail Rule).
            self.record_drop(
                "tcc_repo_backoff_cancelled",
                Some(&claimed.board),
                claimed.task_id.as_ref(),
                None,
                &reason,
                serde_json::json!({
                    "run_id": run_id,
                    "kind": claimed.run.kind,
                    "repos": repo_keys,
                    "project": project,
                    "backoff_until": active.until,
                    "error": active.error,
                }),
                now,
            );
            tracing::info!(
                "{}: {reason}; cancelling claimed {} run {run_id}",
                claimed.board,
                run_kind_str(claimed.run.kind)
            );
            match self
                .client()
                .update_run(
                    run_id,
                    &UpdateRun {
                        state: Some(RunState::Cancelled),
                        reason: Some(reason.clone()),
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
                        "cancelling TCC-backed-off run {run_id} on server: {err:#}; keeping local_runs row active for retry"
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
            return Ok(ClaimedExecution {
                stop_pull_tick: true,
                ..ClaimedExecution::default()
            });
        }

        match self
            .spawn_claimed_llm_run_for_project(
                claimed,
                local_run,
                spawn_progress,
                &board,
                task_detail.as_ref(),
                runner,
                runner_kind,
                repo_key,
                &project,
                now,
            )
            .await
        {
            Ok((exec, git_verified)) => {
                if git_verified {
                    self.clear_tcc_repo_backoff(&repo_keys, &project);
                }
                Ok(exec)
            }
            Err(err) => {
                if let Some(auth_err) = err
                    .chain()
                    .find_map(|cause| cause.downcast_ref::<RunnerSpawnAuthError>())
                {
                    let (until, trail_path) = self.record_runner_auth_backoff(
                        &board.slug,
                        claimed.task_id.as_ref(),
                        Some(run_id),
                        &auth_err.runner,
                        &auth_err.detail,
                        now,
                    );
                    let trail_note = if trail_path.is_some() {
                        "; trail: state/daemon-drops.jsonl"
                    } else {
                        ""
                    };
                    let reason = format!(
                        "{err:#} (runner {} backed off on {} until {}{trail_note})",
                        auth_err.runner,
                        self.ctx.device,
                        until.to_rfc3339()
                    );
                    self.fail_claimed_run(claimed, &reason, now).await;
                    return Ok(ClaimedExecution {
                        runner_auth_backed_off: true,
                        ..ClaimedExecution::default()
                    });
                }
                if let Some(refusal) = crate::worktree::privacy_refusal(&err) {
                    let (until, trail_path) = self.record_tcc_repo_backoff(
                        &board.slug,
                        claimed.task_id.as_ref(),
                        Some(run_id),
                        &repo_keys,
                        &project,
                        &refusal.detail,
                        now,
                    );
                    let trail_note = if trail_path.is_some() {
                        "; trail: state/daemon-drops.jsonl"
                    } else {
                        ""
                    };
                    let reason = format!(
                        "{err:#} (backed off on {} until {}{trail_note})",
                        self.ctx.device,
                        until.to_rfc3339()
                    );
                    self.fail_claimed_run(claimed, &reason, now).await;
                    return Ok(ClaimedExecution {
                        tcc_backed_off: true,
                        ..ClaimedExecution::default()
                    });
                }
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn spawn_claimed_llm_run_for_project(
        &mut self,
        claimed: &ClaimedRun,
        local_run: &mut LocalRunRecord,
        spawn_progress: &mut SpawnProgress,
        board: &Board,
        task_detail: Option<&board_proto::TaskDetail>,
        runner: Arc<dyn Runner>,
        runner_kind: String,
        repo_key: Option<String>,
        project: &Path,
        now: Timestamp,
    ) -> Result<(ClaimedExecution, bool)> {
        let run_id = &claimed.run.id;
        let project = project.to_path_buf();

        let mut after_merge_review = false;
        let include_t3_settle = runner_kind == "t3";
        let (worktree_spec, prompt, model, title) = match claimed.run.kind {
            RunKind::Worker => {
                let task_id = claimed
                    .task_id
                    .as_ref()
                    .context("worker run missing task_id")?;
                let base_branch = self
                    .ctx
                    .config
                    .base_branch(&board.slug, repo_key.as_deref());
                let prepared = self
                    .prepare_worker_worktree(
                        board,
                        task_detail,
                        task_id,
                        Some(run_id),
                        &project,
                        base_branch,
                        now,
                    )
                    .await
                    .context("preparing worker worktree")?;
                let (wt, prior_work) = match prepared {
                    Some(p) => (Some(p.worktree), p.prior_work),
                    None => (None, None),
                };
                let title = claimed.run.title.clone().unwrap_or_else(|| {
                    task_detail
                        .as_ref()
                        .map(|d| format!("{} {}", d.task.id, d.task.title))
                        .unwrap_or_else(|| format!("work {task_id}"))
                });
                let brief = match task_detail.as_ref() {
                    Some(detail) => {
                        let mut base = crate::brief::worker_brief_for_task_with_base(
                            &board.slug,
                            &detail.task,
                            crate::brief::WORKER_CLOSER,
                            include_t3_settle,
                            base_branch,
                        );
                        crate::brief::append_worker_deploy_mode_assignment(
                            &mut base,
                            board.deploy_mode,
                        );
                        crate::brief::append_worker_board_deploy_rules(
                            &mut base,
                            self.ctx
                                .config
                                .worker_board_deploy_rules(&board.slug, &board.repos)
                                .as_deref(),
                        );
                        if let Some(ref pw) = prior_work {
                            crate::brief::append_worker_resume_assignment(
                                &mut base,
                                Some(&pw.branch),
                                pw.pr_url.as_deref(),
                                pw.worktree_based_on_prior,
                            );
                        }
                        let prepacked = prepack::format_worker_context_with_prior(
                            detail,
                            wt.as_ref().map(|w| w.branch.as_str()),
                            repo_key.as_deref(),
                            prior_work.as_ref(),
                        );
                        crate::brief::append_prepacked_context(base, &prepacked)
                    }
                    None => {
                        let mut base = crate::brief::worker_brief_with_options(
                            &board.slug,
                            task_id,
                            crate::brief::WORKER_CLOSER,
                            crate::brief::WorkerBriefOptions {
                                include_climbs: false,
                                include_revisits: false,
                                include_t3_settle,
                            },
                        );
                        crate::brief::append_base_branch_assignment(&mut base, base_branch);
                        crate::brief::append_worker_deploy_mode_assignment(
                            &mut base,
                            board.deploy_mode,
                        );
                        crate::brief::append_worker_board_deploy_rules(
                            &mut base,
                            self.ctx
                                .config
                                .worker_board_deploy_rules(&board.slug, &board.repos)
                                .as_deref(),
                        );
                        if let Some(ref pw) = prior_work {
                            crate::brief::append_worker_resume_assignment(
                                &mut base,
                                Some(&pw.branch),
                                pw.pr_url.as_deref(),
                                pw.worktree_based_on_prior,
                            );
                        }
                        base
                    }
                };
                (wt, brief, self.ctx.config.thread_model.clone(), title)
            }
            RunKind::Review => {
                let detail = task_detail
                    .as_ref()
                    .context("review run missing task detail")?;
                let review_runs = match self
                    .client()
                    .list_runs(&board_proto::RunFilter {
                        task: Some(detail.task.id.clone()),
                        kind: Some(RunKind::Review),
                        origin: Some(board_proto::RunOrigin::Managed),
                        limit: Some(50),
                        ..board_proto::RunFilter::default()
                    })
                    .await
                {
                    Ok(runs) => runs,
                    Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => Vec::new(),
                    Err(err) => {
                        return Err(
                            err.context(format!("listing review runs for {}", detail.task.id))
                        );
                    }
                };
                let server_marked_after_merge = claimed
                    .run
                    .title
                    .as_deref()
                    .is_some_and(|t| t.starts_with("after-merge "));
                let after_merge_pass = {
                    let from_standing =
                        match crate::deterministic_runner::standing_review(detail, &review_runs) {
                            crate::deterministic_runner::StandingReview::Passed(pass)
                                if !judges::after_merge_checks(&pass.text).is_empty()
                                    && judges::has_after_merge_ready_note_after(
                                        detail, pass.id,
                                    ) =>
                            {
                                Some(pass)
                            }
                            _ => None,
                        };
                    // Also trust a server-dispatched `after-merge ...` review when the
                    // pre-merge pass was authorized via legacy `judges`/`board_updated`
                    // records without a `JUDGE_NOTE` (still verified by the dispatcher's
                    // own `AFTER_MERGE_READY_NOTE` after that pass).
                    from_standing.or_else(|| {
                        if !server_marked_after_merge {
                            return None;
                        }
                        judges::pending_after_merge_pass(detail)
                    })
                };
                if board.deploy_mode == board_proto::DeployMode::Manual
                    && (after_merge_pass.is_some() || server_marked_after_merge)
                {
                    let reason = clip_run_reason(&format!(
                        "cancelled obsolete after-merge review run: board {} deploy_mode is manual",
                        board.slug
                    ));
                    let outcome = serde_json::json!({
                        "status": "cancelled_manual_deploy",
                        "board": board.slug,
                        "skipped_llm": true,
                    });
                    match self
                        .client()
                        .update_run(
                            run_id,
                            &UpdateRun {
                                state: Some(RunState::Cancelled),
                                reason: Some(reason.clone()),
                                outcome: Some(Some(outcome.clone())),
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
                                "cancelling manual-deploy after-merge run {run_id} on server: {err:#}; keeping local_runs row active for retry"
                            );
                            self.defer_local_run_terminal_sync(
                                run_id,
                                &PendingTerminalSync {
                                    server_state: RunState::Cancelled,
                                    local_state: LocalRunState::Cancelled,
                                    reason: Some(reason),
                                    outcome: Some(outcome),
                                },
                                true,
                                Some(local_run_from_claimed(claimed, LocalRunState::Intent, now)),
                                now,
                            );
                        }
                    }
                    let _ = self.db.remove_resource(&format!("run:{run_id}"));
                    return Ok((ClaimedExecution::default(), false));
                }
                let tasks = if claimed.tasks.is_empty() {
                    vec![detail.task.id.clone()]
                } else {
                    claimed.tasks.clone()
                };
                if let Some(pass) = after_merge_pass {
                    after_merge_review = true;
                    let info = judges::after_merge_ready_info(detail, pass.id);
                    let pr_url = info.as_ref().and_then(|i| i.pr_url.clone()).or_else(|| {
                        match judges::passed_pr(detail, pass, &board.repos) {
                            judges::PassedPr::Url(url) => Some(url),
                            _ => None,
                        }
                    });
                    let base_ref = info.as_ref().and_then(|i| i.base_ref.as_deref());
                    let merge_commit = info.as_ref().and_then(|i| i.merge_commit.as_deref());
                    let default_base = self
                        .ctx
                        .config
                        .base_branch(&board.slug, repo_key.as_deref());
                    let (wt, mut worktree_note) = self
                        .prepare_after_merge_worktree(
                            &detail.task.id,
                            &project,
                            pr_url.as_deref(),
                            base_ref,
                            merge_commit,
                            default_base,
                            now,
                        )
                        .await?;
                    if runner_kind == "t3"
                        && wt.is_some()
                        && let Some(cache_note) = self
                            .t3_review_build_cache_note(
                                &project,
                                repo_key.as_deref(),
                                &tasks,
                                run_id.as_str(),
                            )
                            .await
                    {
                        worktree_note = Some(append_worktree_note(worktree_note, &cache_note));
                    }
                    let mut brief = crate::brief::judge_brief_with_options(
                        crate::brief::JudgeKind::AfterMerge,
                        &board.slug,
                        &tasks,
                        worktree_note.as_deref(),
                        include_t3_settle,
                    );
                    crate::brief::append_judge_board_deploy_rules(
                        &mut brief,
                        self.ctx
                            .config
                            .judge_board_deploy_rules(
                                &board.slug,
                                &board.repos,
                                crate::brief::JudgeKind::AfterMerge,
                            )
                            .as_deref(),
                    );
                    let mut prepacked = prepack::format_review_context(detail);
                    for extra_id in tasks.iter().filter(|id| *id != &detail.task.id) {
                        if let Ok(extra_detail) = self.client().task(extra_id).await {
                            prepacked.push_str("\n\n---\n\n");
                            prepacked.push_str(&prepack::format_review_context(&extra_detail));
                        }
                    }
                    let brief = crate::brief::append_prepacked_context(brief, &prepacked);
                    let title = claimed.run.title.clone().unwrap_or_else(|| {
                        format!("after-merge {} {}", detail.task.id, detail.task.title)
                    });
                    let effort = classify_review_effort(&detail.task, true, &[], false, false);
                    let model = self.ctx.config.model_for_review(effort, &runner_kind);
                    tracing::debug!(
                        "{}: after-merge review effort={effort:?} runner={runner_kind}",
                        detail.task.id
                    );
                    (wt, brief, model, title)
                } else {
                    let observed_at = detail
                        .notes
                        .iter()
                        .map(|n| n.at)
                        .chain(std::iter::once(detail.task.updated_at))
                        .max()
                        .unwrap_or(detail.task.updated_at);
                    // Older-server fallback: if a server without per-task review deferral
                    // cooldown immediately re-offers the exact same unchanged task in the
                    // same reconcile tick, cancel and engage device-side `review_waits`.
                    if let Some(&(prev_until, prev_observed)) =
                        self.review_deferred_this_tick.get(&detail.task.id)
                        && observed_at <= prev_observed
                    {
                        let reason = format!(
                            "review for {} already deferred until {}; engaging fallback backoff",
                            detail.task.id,
                            prev_until.to_rfc3339()
                        );
                        self.cancel_pre_review_run(
                            claimed,
                            &reason,
                            Some(serde_json::json!({
                                "status": "review_ci_pending",
                                "skipped_llm": true,
                                "defer_secs": (prev_until - now).num_seconds().clamp(1, 300),
                            })),
                            now,
                        )
                        .await;
                        self.review_waits
                            .record(detail.task.id.clone(), prev_until, observed_at);
                        return Ok((
                            ClaimedExecution {
                                deferred_review: true,
                                ..ClaimedExecution::default()
                            },
                            false,
                        ));
                    }
                    let (wt, mut worktree_note, pr_view) = match self
                        .prepare_claimed_review_worktree(
                            board,
                            detail,
                            repo_key.as_deref(),
                            &project,
                            now,
                        )
                        .await?
                    {
                        ReviewPrep::Ready(wt, note, pr) => (wt, note, pr),
                        ReviewPrep::ConflictingPr { url, pr } => {
                            let dispatch_agent = self.ensure_dispatch_registered().await?;
                            // Attach `dispatch:<device>` to this leased review run so the server
                            // grants coordinator rights (`LIVE_RUN_RIGHTS`) to record the Trail
                            // Rule decision note and reopen the task without starting an LLM run.
                            self.client()
                                .update_run(
                                    run_id,
                                    &UpdateRun {
                                        agent_id: Some(Some(dispatch_agent.clone())),
                                        ..UpdateRun::default()
                                    },
                                )
                                .await
                                .with_context(|| {
                                    format!(
                                        "attaching {dispatch_agent} to review run {run_id} for conflict bounce"
                                    )
                                })?;
                            let agent_client =
                                self.client().with_agent(Some(dispatch_agent.clone()));
                            let bounced = judges::reopen_conflicting_review_task(
                                &dispatch_agent,
                                &agent_client,
                                detail,
                                &url,
                                &pr,
                                Some(run_id),
                            )
                            .await?;
                            if bounced {
                                self.state.merges.remove(&detail.task.id);
                            }
                            let reason = clip_run_reason(&format!(
                                "skipped LLM review judge: {url} reports CONFLICTING/DIRTY merge state; {}",
                                if bounced {
                                    format!("reopened {} for conflict rework", detail.task.id)
                                } else {
                                    format!("{} was no longer in review", detail.task.id)
                                }
                            ));
                            let outcome = serde_json::json!({
                                "status": if bounced {
                                    "conflict_rework_bounced"
                                } else {
                                    "noop"
                                },
                                "pr_url": url,
                                "head_oid": pr.head_oid,
                                "head_ref": pr.head_ref,
                                "base_ref": pr.base_ref,
                                "skipped_llm": true,
                            });
                            self.cancel_pre_review_run(claimed, &reason, Some(outcome), now)
                                .await;
                            return Ok((ClaimedExecution::default(), false));
                        }
                        ReviewPrep::FailedChecks {
                            url,
                            pr,
                            failed_checks,
                        } => {
                            let dispatch_agent = self.ensure_dispatch_registered().await?;
                            self.client()
                                .update_run(
                                    run_id,
                                    &UpdateRun {
                                        agent_id: Some(Some(dispatch_agent.clone())),
                                        ..UpdateRun::default()
                                    },
                                )
                                .await
                                .with_context(|| {
                                    format!(
                                        "attaching {dispatch_agent} to review run {run_id} for failed-CI bounce"
                                    )
                                })?;
                            let agent_client =
                                self.client().with_agent(Some(dispatch_agent.clone()));
                            let bounced = judges::reopen_failed_checks_review_task(
                                &dispatch_agent,
                                &agent_client,
                                detail,
                                &url,
                                &pr,
                                &failed_checks,
                                Some(run_id),
                            )
                            .await?;
                            if bounced {
                                self.state.merges.remove(&detail.task.id);
                            }
                            let checks_list = if failed_checks.is_empty() {
                                "required CI checks".to_owned()
                            } else {
                                failed_checks.join(", ")
                            };
                            let reason = clip_run_reason(&format!(
                                "skipped LLM review judge: {url} has failing checks ({checks_list}); {}",
                                if bounced {
                                    format!("reopened {} for CI rework", detail.task.id)
                                } else {
                                    format!("{} was no longer in review", detail.task.id)
                                }
                            ));
                            let outcome = serde_json::json!({
                                "status": if bounced {
                                    "failed_checks_bounced"
                                } else {
                                    "noop"
                                },
                                "pr_url": url,
                                "head_oid": pr.head_oid,
                                "head_ref": pr.head_ref,
                                "base_ref": pr.base_ref,
                                "failed_checks": failed_checks,
                                "skipped_llm": true,
                            });
                            self.cancel_pre_review_run(claimed, &reason, Some(outcome), now)
                                .await;
                            return Ok((ClaimedExecution::default(), false));
                        }
                        ReviewPrep::BranchUpdated { url, pr } => {
                            let defer_secs = judges::REVIEW_CI_POLL.num_seconds();
                            let reason = clip_run_reason(&format!(
                                "{} {url} from `{}`; deferring LLM review until fresh checks settle",
                                judges::REVIEW_BRANCH_UPDATED_REASON_PREFIX,
                                pr.base_ref
                            ));
                            tracing::info!("{}: {reason}", detail.task.id);
                            let outcome = serde_json::json!({
                                "status": "review_branch_updated",
                                "pr_url": url,
                                "head_oid": pr.head_oid,
                                "head_ref": pr.head_ref,
                                "base_ref": pr.base_ref,
                                "defer_secs": defer_secs,
                                "skipped_llm": true,
                            });
                            self.cancel_pre_review_run(claimed, &reason, Some(outcome), now)
                                .await;
                            self.review_deferred_this_tick.insert(
                                detail.task.id.clone(),
                                (now + judges::REVIEW_CI_POLL, observed_at),
                            );
                            return Ok((ClaimedExecution::default(), false));
                        }
                        ReviewPrep::WaitForCi {
                            url,
                            pr,
                            wait_until,
                        } => {
                            let remaining_secs = (wait_until - now).num_seconds().max(1);
                            let defer_secs =
                                remaining_secs.min(judges::REVIEW_CI_POLL.num_seconds());
                            let reason = clip_run_reason(&format!(
                                "deferring LLM review for {} while PR {url} checks are pending (cap until {})",
                                detail.task.id,
                                wait_until.to_rfc3339()
                            ));
                            tracing::info!("{}: {reason}", detail.task.id);
                            let outcome = serde_json::json!({
                                "status": "review_ci_pending",
                                "pr_url": url,
                                "head_oid": pr.head_oid,
                                "head_ref": pr.head_ref,
                                "base_ref": pr.base_ref,
                                "wait_until": wait_until.to_rfc3339(),
                                "defer_secs": defer_secs,
                                "skipped_llm": true,
                            });
                            self.cancel_pre_review_run(claimed, &reason, Some(outcome), now)
                                .await;
                            self.review_deferred_this_tick.insert(
                                detail.task.id.clone(),
                                (now + TimeDelta::seconds(defer_secs), observed_at),
                            );
                            return Ok((ClaimedExecution::default(), false));
                        }
                        ReviewPrep::WaitForPr(until) => {
                            let remaining_secs = (until - now).num_seconds().max(1);
                            let defer_secs =
                                remaining_secs.min(judges::REVIEW_CI_POLL.num_seconds());
                            let reason = format!(
                                "waiting for PR or branch push for {} until {}",
                                detail.task.id,
                                until.to_rfc3339()
                            );
                            tracing::info!("{}: {reason}", detail.task.id);
                            let outcome = serde_json::json!({
                                "status": "review_pr_wait",
                                "wait_until": until.to_rfc3339(),
                                "defer_secs": defer_secs,
                                "skipped_llm": true,
                            });
                            self.cancel_pre_review_run(claimed, &reason, Some(outcome), now)
                                .await;
                            self.review_deferred_this_tick.insert(
                                detail.task.id.clone(),
                                (now + TimeDelta::seconds(defer_secs), observed_at),
                            );
                            return Ok((ClaimedExecution::default(), true));
                        }
                    };
                    // Deterministic $0 patch-id review carryover: when the task already has a
                    // prior authorized `review: pass` on head H1 for this PR, and the PR head
                    // advanced cleanly to H2 solely via base-branch merges with identical
                    // non-empty `git patch-id --stable` and passing CI on H2, carry forward
                    // `review: pass` (preserving any `after merge:` lines) without spawning
                    // another Review LLM.
                    if tasks.len() == 1
                        && claimed.task_id.as_ref() == Some(&detail.task.id)
                        && Box::pin(self.try_patch_id_review_carryover(
                            claimed,
                            detail,
                            &review_runs,
                            &board.repos,
                            pr_view.as_deref(),
                            &project,
                            now,
                        ))
                        .await?
                    {
                        return Ok((ClaimedExecution::default(), false));
                    }
                    if runner_kind == "t3"
                        && wt.is_some()
                        && let Some(cache_note) = self
                            .t3_review_build_cache_note(
                                &project,
                                repo_key.as_deref(),
                                &tasks,
                                run_id.as_str(),
                            )
                            .await
                    {
                        worktree_note = Some(append_worktree_note(worktree_note, &cache_note));
                    }
                    let mut brief = crate::brief::judge_brief_with_options(
                        crate::brief::JudgeKind::Review,
                        &board.slug,
                        &tasks,
                        worktree_note.as_deref(),
                        include_t3_settle,
                    );
                    crate::brief::append_review_deploy_mode_assignment(
                        &mut brief,
                        board.deploy_mode,
                    );
                    crate::brief::append_review_board_repos_assignment(&mut brief, &board.repos);
                    crate::brief::append_judge_board_deploy_rules(
                        &mut brief,
                        self.ctx
                            .config
                            .judge_board_deploy_rules(
                                &board.slug,
                                &board.repos,
                                crate::brief::JudgeKind::Review,
                            )
                            .as_deref(),
                    );
                    let prepacked = prepack::build_review_context_with_files(
                        detail,
                        pr_view.as_deref(),
                        &project,
                        wt.as_ref().map(|w| w.base.as_str()),
                    )
                    .await;
                    // Tier 0 ($0 deterministic auto-pass): skip spawning an LLM review judge
                    // when adaptive review is enabled on a single-task pre-merge review that
                    // satisfies every strict fast-path gate simultaneously.
                    if self.ctx.config.adaptive_review_effort()
                        && tasks.len() == 1
                        && claimed.task_id.as_ref() == Some(&detail.task.id)
                    {
                        let dispatch_agent = self.dispatch_agent();
                        let diff_summary = judges::Tier0DiffSummary {
                            changed_files: &prepacked.changed_files,
                            files_truncated: prepacked.files_truncated,
                            line_counts: prepacked.line_counts,
                            diff_stat: prepacked.diff_stat.as_deref(),
                            head_oid_verified: prepacked.head_oid_verified,
                        };
                        let fleet_devices: Option<Vec<board_proto::DeviceName>> = if !detail
                            .task
                            .acceptance
                            .trim()
                            .is_empty()
                            && !judges::has_live_host_or_deploy_acceptance(
                                &detail.task.acceptance,
                                &[],
                            ) {
                            match self.client().list_devices().await {
                                Ok(ds) => Some(ds.into_iter().map(|d| d.name).collect()),
                                Err(err) => {
                                    tracing::warn!(
                                        task = %detail.task.id,
                                        error = %err,
                                        "list_devices failed during Tier 0 review evaluation; failing closed to LLM review"
                                    );
                                    None
                                }
                            }
                        } else {
                            Some(Vec::new())
                        };
                        match judges::evaluate_tier0_review_fast_path(
                            detail,
                            &board.repos,
                            &board.requires,
                            fleet_devices.as_deref(),
                            pr_view.as_deref(),
                            &diff_summary,
                            &dispatch_agent,
                        ) {
                            judges::Tier0Decision::Pass(evidence) => {
                                let dispatch_agent = self.ensure_dispatch_registered().await?;
                                self.client()
                                    .update_run(
                                        run_id,
                                        &UpdateRun {
                                            state: Some(RunState::Running),
                                            agent_id: Some(Some(dispatch_agent.clone())),
                                            lease_ttl_secs: Some(RUN_LEASE_TTL_SECS_DEFAULT),
                                            ..UpdateRun::default()
                                        },
                                    )
                                    .await
                                    .with_context(|| {
                                        format!(
                                            "marking review run {run_id} running with {dispatch_agent} for Tier 0 deterministic auto-pass"
                                        )
                                    })?;
                                let agent_client =
                                    self.client().with_agent(Some(dispatch_agent.clone()));
                                let recorded = match judges::record_tier0_review_pass(
                                    &dispatch_agent,
                                    &agent_client,
                                    detail,
                                    &evidence,
                                    Some(run_id),
                                )
                                .await
                                {
                                    Ok(recorded) => recorded,
                                    Err(err) => {
                                        let reason = clip_run_reason(&format!(
                                            "Tier 0 deterministic review auto-pass failed writing decision note: {err:#}"
                                        ));
                                        self.cancel_pre_review_run(
                                            claimed,
                                            &reason,
                                            Some(serde_json::json!({
                                                "status": "tier0_note_write_failed",
                                                "tier": 0,
                                                "skipped_llm": true,
                                            })),
                                            now,
                                        )
                                        .await;
                                        return Err(err);
                                    }
                                };
                                let total_lines =
                                    evidence.additions.saturating_add(evidence.deletions);
                                let outcome = serde_json::json!({
                                    "status": if recorded {
                                        "tier0_deterministic_pass"
                                    } else {
                                        "noop"
                                    },
                                    "tier": 0,
                                    "basis": evidence.basis.as_str(),
                                    "pr_url": evidence.pr_url,
                                    "head_oid": evidence.head_oid,
                                    "changed_files": evidence.changed_files,
                                    "additions": evidence.additions,
                                    "deletions": evidence.deletions,
                                    "passed_checks": evidence.passed_checks,
                                    "skipped_llm": true,
                                });
                                if recorded {
                                    let reason = clip_run_reason(&format!(
                                        "Tier 0 deterministic review auto-pass ({}, {} file(s), {total_lines} lines, green CI on {})",
                                        evidence.basis.as_str(),
                                        evidence.changed_files.len(),
                                        evidence.head_oid.chars().take(12).collect::<String>(),
                                    ));
                                    self.finish_pre_review_run(
                                        claimed,
                                        RunState::Succeeded,
                                        &reason,
                                        Some(outcome),
                                        now,
                                    )
                                    .await;
                                } else {
                                    let reason = clip_run_reason(&format!(
                                        "Tier 0 deterministic review auto-pass skipped: {} was no longer in review",
                                        detail.task.id
                                    ));
                                    self.cancel_pre_review_run(
                                        claimed,
                                        &reason,
                                        Some(outcome),
                                        now,
                                    )
                                    .await;
                                }
                                return Ok((ClaimedExecution::default(), false));
                            }
                            judges::Tier0Decision::Skip(why) => {
                                tracing::debug!(
                                    "{}: tier0 review fast-path skipped ({why})",
                                    detail.task.id
                                );
                            }
                        }
                    }
                    let has_prior_fail = judges::has_prior_review_fail_or_finding(&detail.notes);
                    let effort = classify_review_effort(
                        &detail.task,
                        false,
                        &prepacked.changed_files,
                        prepacked.files_truncated,
                        has_prior_fail,
                    );
                    let model = self.ctx.config.model_for_review(effort, &runner_kind);
                    tracing::debug!(
                        "{}: pre-merge review effort={effort:?} size={:?} files={} truncated={} prior_fail={} runner={runner_kind}",
                        detail.task.id,
                        detail.task.size,
                        prepacked.changed_files.len(),
                        prepacked.files_truncated,
                        has_prior_fail
                    );
                    let brief = crate::brief::append_prepacked_context_with_limit(
                        brief,
                        &prepacked.text,
                        crate::brief::REVIEW_PREPACKED_CONTEXT_CHARS_MAX,
                    );
                    let title = claimed.run.title.clone().unwrap_or_else(|| {
                        format!("review {} {}", detail.task.id, detail.task.title)
                    });
                    (wt, brief, model, title)
                }
            }
            RunKind::Verdict | RunKind::Triage | RunKind::Goal => {
                let (judge_kind, brief_kind) = match claimed.run.kind {
                    RunKind::Verdict => (JudgeKind::Verdict, crate::brief::JudgeKind::Verdict),
                    RunKind::Triage => (JudgeKind::Triage, crate::brief::JudgeKind::Triage),
                    RunKind::Goal => (JudgeKind::Goal, crate::brief::JudgeKind::Goal),
                    _ => unreachable!(),
                };
                let target_tasks: Vec<TaskId> = if claimed.tasks.is_empty() {
                    claimed.task_id.iter().cloned().collect()
                } else {
                    claimed.tasks.clone()
                };
                let working_branch = (brief_kind == crate::brief::JudgeKind::Verdict)
                    .then(|| {
                        crate::brief::resolve_working_branch(
                            &self.ctx.config,
                            &board.slug,
                            &board.repos,
                            repo_key.as_deref(),
                            &project,
                        )
                    })
                    .flatten();
                let mut brief = crate::brief::judge_brief_for_branch(
                    brief_kind,
                    &board.slug,
                    &target_tasks,
                    None,
                    working_branch.as_deref(),
                    include_t3_settle,
                );
                crate::brief::append_judge_board_deploy_rules(
                    &mut brief,
                    self.ctx
                        .config
                        .judge_board_deploy_rules(&board.slug, &board.repos, brief_kind)
                        .as_deref(),
                );
                let prepacked = match claimed.run.kind {
                    RunKind::Triage => {
                        prepack::build_triage_context(
                            self.client(),
                            &board.slug,
                            &target_tasks,
                            &project,
                        )
                        .await
                    }
                    RunKind::Verdict => {
                        prepack::build_verdict_context(
                            self.client(),
                            &board.slug,
                            &board.goal,
                            &board.repos,
                            &target_tasks,
                        )
                        .await
                    }
                    RunKind::Goal => {
                        prepack::build_goal_context(self.client(), board, target_tasks.first(), now)
                            .await
                    }
                    _ => String::new(),
                };
                let brief = crate::brief::append_prepacked_context(brief, &prepacked);
                let title = claimed
                    .run
                    .title
                    .clone()
                    .unwrap_or_else(|| format!("{} {}", brief_kind.as_str(), board.slug));
                (
                    None,
                    brief,
                    self.ctx
                        .config
                        .model_for_judge_run(judge_kind, &runner_kind),
                    title,
                )
            }
            RunKind::Curate => {
                let brief = crate::brief::judge_brief_with_options(
                    crate::brief::JudgeKind::Curate,
                    &board.slug,
                    &[],
                    None,
                    include_t3_settle,
                );
                let prepacked =
                    prepack::build_curate_context(self.client(), board, &project, now).await;
                let brief = crate::brief::append_prepacked_context_with_limit(
                    brief,
                    &prepacked,
                    crate::brief::CURATE_PREPACKED_CONTEXT_CHARS_MAX,
                );
                let title = claimed
                    .run
                    .title
                    .clone()
                    .unwrap_or_else(|| format!("curate {}", board.slug));
                (
                    None,
                    brief,
                    self.ctx.config.model_for_curate_run(&runner_kind),
                    title,
                )
            }
            RunKind::Command => {
                let title = claimed
                    .run
                    .title
                    .clone()
                    .unwrap_or_else(|| format!("command {run_id}"));
                let prompt = title.clone();
                (None, prompt, self.ctx.config.thread_model.clone(), title)
            }
            _ => anyhow::bail!("unsupported LLM run kind {:?}", claimed.run.kind),
        };

        let use_daemon_worktree = runner_kind != "t3";
        let mut worktree_id: Option<String> = None;
        let mut worktree_path: Option<PathBuf> = None;
        let mut branch: Option<String> = worktree_spec.as_ref().map(|w| w.branch.clone());

        let git_verified = worktree_spec.is_some();
        let (workdir, spec_worktree) = if use_daemon_worktree && let Some(spec) = &worktree_spec {
            let purpose = match claimed.run.kind {
                RunKind::Worker => crate::worktree::WorktreePurpose::Worker,
                _ => crate::worktree::WorktreePurpose::Review,
            };
            let managed = self
                .worktrees
                .create(
                    &project,
                    repo_key.as_deref(),
                    run_id.as_str(),
                    spec,
                    purpose,
                    now,
                )
                .await
                .context("creating daemon-managed worktree")?;
            spawn_progress.worktree_id = Some(managed.id.clone());
            if claimed.run.kind == RunKind::Review {
                let seed_tasks: Vec<TaskId> = if claimed.tasks.is_empty() {
                    claimed.task_id.iter().cloned().collect()
                } else {
                    claimed.tasks.clone()
                };
                self.seed_review_worktree_build_cache(
                    &project,
                    repo_key.as_deref(),
                    &seed_tasks,
                    run_id.as_str(),
                    &managed.path,
                    now,
                )
                .await;
            } else if claimed.run.kind == RunKind::Worker {
                self.seed_worker_worktree_build_cache(
                    &project,
                    repo_key.as_deref(),
                    claimed.task_id.as_ref(),
                    run_id.as_str(),
                    &managed.path,
                    now,
                )
                .await;
            }
            worktree_id = Some(managed.id);
            worktree_path = Some(managed.path.clone());
            branch = Some(managed.branch);
            (managed.path, None)
        } else {
            (project.clone(), worktree_spec)
        };

        // Re-verify worker task readiness right before transitioning `leased -> starting`:
        // worktree creation and build-cache seeding can take several seconds, during which
        // blockers may be attached or `auto`/status/owner may change (agent-board-1165).
        // Checking client-side here avoids transitioning to `starting` or spawning a doomed
        // worker even against older servers; the server also enforces this atomically on
        // `PATCH /v1/runs/{id}`.
        if claimed.run.kind == RunKind::Worker
            && let Some(tid) = claimed.task_id.as_ref()
        {
            match self.client().task(tid).await {
                Ok(fresh) if !worker_eligible(&fresh.task) => {
                    if let Some(wt_id) = worktree_id.as_deref() {
                        spawn_progress.worktree_id = None;
                        self.cleanup_worktree(wt_id, now).await;
                    }
                    let cause = worker_ineligible_cause(&fresh.task);
                    local_run.state = LocalRunState::Cancelled;
                    local_run.updated_at = now;
                    self.cancel_stale_claimed_worker(
                        claimed,
                        &cause,
                        worker_ineligible_subject(&fresh.task, Some(run_id)),
                        now,
                    )
                    .await;
                    return Ok((ClaimedExecution::default(), git_verified));
                }
                Ok(_) => {}
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                    if let Some(wt_id) = worktree_id.as_deref() {
                        spawn_progress.worktree_id = None;
                        self.cleanup_worktree(wt_id, now).await;
                    }
                    let cause = format!("task {tid} not found before worker start");
                    local_run.state = LocalRunState::Cancelled;
                    local_run.updated_at = now;
                    self.cancel_stale_claimed_worker(
                        claimed,
                        &cause,
                        serde_json::json!({
                            "run_id": run_id,
                            "task": tid,
                            "error": "not_found",
                        }),
                        now,
                    )
                    .await;
                    return Ok((ClaimedExecution::default(), git_verified));
                }
                Err(err) => {
                    if let Some(wt_id) = worktree_id.as_deref() {
                        spawn_progress.worktree_id = None;
                        self.cleanup_worktree(wt_id, now).await;
                    }
                    return Err(err.context(format!(
                        "re-reading {tid} before transitioning worker run {run_id} to starting"
                    )));
                }
            }
        }

        // Verify the worktree / working directory still exists on disk before transitioning
        // to `starting` (build-cache seeding and task eligibility checks can take seconds).
        if let Err(err) = self.verify_run_workdir_before_spawn(
            &claimed.board,
            claimed.task_id.as_ref(),
            Some(run_id),
            run_kind_str(claimed.run.kind),
            &runner_kind,
            &workdir,
            worktree_id.as_deref(),
            branch.as_deref(),
            "pre_starting",
            now,
        ) {
            if let Some(wt_id) = worktree_id.as_deref() {
                self.cleanup_worktree(wt_id, now).await;
            }
            return Err(err);
        }

        // Transition local + server state to `starting` before spawning.
        local_run.runner = runner_kind.clone();
        local_run.worktree_path = worktree_path.clone().or_else(|| Some(workdir.clone()));
        local_run.branch = branch.clone();
        local_run.state = LocalRunState::Starting;
        local_run.updated_at = now;
        self.db.upsert_local_run(local_run)?;

        // Pre-assign a unique `antigravity:<run_id>` identity for ACP runs BEFORE spawning so
        // `AcpRunner` injects `BOARD_AGENT` into the ACP process environment (which `board mcp`
        // inherits at startup before `session/new`), and bind it on the server in `Starting` so
        // Call #1 already holds live managed run rights and never creates a duplicate interactive run.
        let preassigned_agent_id = claimed.run.agent_id.clone().or_else(|| {
            (runner_kind == "acp")
                .then(|| format!("antigravity:{run_id}").parse::<AgentId>().ok())
                .flatten()
        });

        let cwd_str = workdir.to_string_lossy().into_owned();
        if let Err(err) = self
            .client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(RunState::Starting),
                    agent_id: preassigned_agent_id.clone().map(Some),
                    worktree_branch: branch.clone().map(Some),
                    cwd: Some(Some(cwd_str.clone())),
                    ..UpdateRun::default()
                },
            )
            .await
        {
            if let Some(wt_id) = worktree_id.as_deref() {
                spawn_progress.worktree_id = None;
                self.cleanup_worktree(wt_id, now).await;
            }
            if claimed.run.kind == RunKind::Worker
                && error_code(&err) == Some(ErrorCode::ClaimRefused)
            {
                self.settle_server_cancelled_worker_run(
                    claimed,
                    local_run,
                    "leased->starting",
                    preassigned_agent_id.as_ref(),
                    None,
                    &err,
                    now,
                );
                return Ok((ClaimedExecution::default(), git_verified));
            }
            return Err(err.context("marking claimed run starting"));
        }

        let mut metadata = BTreeMap::from([
            ("board".to_owned(), claimed.board.to_string()),
            ("kind".to_owned(), run_kind_str(claimed.run.kind).to_owned()),
            ("run_id".to_owned(), run_id.to_string()),
        ]);
        if let Some(tid) = &claimed.task_id {
            metadata.insert("task".to_owned(), tid.to_string());
        }
        if let Some(agent_id) = &preassigned_agent_id {
            metadata.insert("agent_id".to_owned(), agent_id.to_string());
        }
        let spec = RunSpec {
            run_id: run_id.to_string(),
            title: title.clone(),
            prompt,
            model,
            worktree: spec_worktree,
            metadata,
        };
        // Re-verify workdir/worktree existence right before invoking `runner.spawn` in case
        // the directory disappeared during the `starting` network round-trip.
        if let Err(err) = self.verify_run_workdir_before_spawn(
            &claimed.board,
            claimed.task_id.as_ref(),
            Some(run_id),
            run_kind_str(claimed.run.kind),
            &runner_kind,
            &workdir,
            worktree_id.as_deref(),
            branch.as_deref(),
            "pre_spawn",
            now,
        ) {
            if let Some(wt_id) = worktree_id.as_deref() {
                self.cleanup_worktree(wt_id, now).await;
            }
            return Err(err);
        }
        let handle = match runner.spawn(&spec, &workdir).await {
            Ok(handle) => {
                spawn_progress.handle = Some(handle.clone());
                self.invalidate_interactive_running_cache();
                self.clear_runner_auth_backoff(&runner_kind);
                handle
            }
            Err(err) => {
                if let Some(wt_id) = worktree_id.as_deref() {
                    spawn_progress.worktree_id = None;
                    self.cleanup_worktree(wt_id, now).await;
                }
                let detail = format!("{err:#}");
                if is_runner_auth_error(&detail) {
                    return Err(anyhow::Error::new(RunnerSpawnAuthError {
                        runner: runner_kind.clone(),
                        detail,
                    })
                    .context(format!("spawning {runner_kind} runner for {run_id}")));
                }
                return Err(err.context(format!("spawning {runner_kind} runner for {run_id}")));
            }
        };
        let agent_id = match handle.resolve_agent_id() {
            Ok(id) => id,
            Err(err) => {
                self.cancel_and_maybe_cleanup_after_spawn(
                    &*runner,
                    &handle,
                    worktree_id.as_deref(),
                    claimed,
                    "invalid agent id",
                    now,
                )
                .await;
                return Err(err);
            }
        };

        let updated = match self
            .client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(RunState::Running),
                    agent_id: Some(Some(agent_id.clone())),
                    worktree_branch: branch.clone().map(Some),
                    cwd: Some(Some(cwd_str)),
                    lease_ttl_secs: Some(RUN_LEASE_TTL_SECS_DEFAULT),
                    ..UpdateRun::default()
                },
            )
            .await
        {
            Ok(updated) => updated,
            Err(err) => {
                let server_cancelled_worker = claimed.run.kind == RunKind::Worker
                    && error_code(&err) == Some(ErrorCode::ClaimRefused);
                let cancel_reason = if server_cancelled_worker {
                    "server auto-cancelled ineligible worker run"
                } else {
                    "marking claimed run running failed"
                };
                self.cancel_and_maybe_cleanup_after_spawn(
                    &*runner,
                    &handle,
                    worktree_id.as_deref(),
                    claimed,
                    cancel_reason,
                    now,
                )
                .await;
                if server_cancelled_worker {
                    self.settle_server_cancelled_worker_run(
                        claimed,
                        local_run,
                        "starting->running",
                        Some(&agent_id),
                        Some(handle.native_id.as_str()),
                        &err,
                        now,
                    );
                    return Ok((ClaimedExecution::default(), git_verified));
                }
                return Err(err.context("marking claimed run running"));
            }
        };

        let managed = ManagedRun {
            run_id: run_id.clone(),
            board: claimed.board.clone(),
            kind: claimed.run.kind,
            task_id: claimed.task_id.clone(),
            tasks: claimed.tasks.clone(),
            runner: handle.runner.clone(),
            native_id: Some(handle.native_id.clone()),
            agent_id: Some(agent_id.clone()),
            repo: repo_key.clone(),
            project: Some(project.clone()),
            worktree_id: worktree_id.clone(),
            worktree_path: handle.workdir.clone().or(worktree_path).or(Some(workdir)),
            branch: branch.clone(),
            cost_units: claimed.run.cost_units,
            title,
            started_at: now,
            last_renewed_at: Some(now),
            lease_expires_at: updated.lease_expires_at,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        };
        local_run.runner = handle.runner.clone();
        local_run.session_id = Some(handle.native_id.clone());
        local_run.state = LocalRunState::Running;
        local_run.lease_expires_at = updated.lease_expires_at;
        local_run.updated_at = now;
        local_run.meta_json = serde_json::to_string(&managed).ok();
        if let Err(err) = self.db.upsert_local_run(local_run).and_then(|()| {
            self.state.managed_runs.insert(run_id.clone(), managed);
            self.sync_resource_ledger(now);
            self.save_at(now)
        }) {
            self.state.managed_runs.remove(run_id);
            self.cancel_and_maybe_cleanup_after_spawn(
                &*runner,
                &handle,
                worktree_id.as_deref(),
                claimed,
                "persisting running state failed",
                now,
            )
            .await;
            return Err(err);
        }

        if claimed.run.kind == RunKind::Worker
            && handle.runner == "t3"
            && worktree_id.is_none()
            && git_verified
            && let Some(t3_wt) = self
                .seed_t3_worker_worktree(
                    &project,
                    repo_key.as_deref(),
                    claimed.task_id.as_ref(),
                    run_id.as_str(),
                    &handle,
                    branch.as_deref(),
                    now,
                )
                .await
        {
            if let Some(entry) = self.state.managed_runs.get_mut(run_id) {
                entry.worktree_path = Some(t3_wt.clone());
                local_run.meta_json = serde_json::to_string(entry).ok();
            }
            local_run.worktree_path = Some(t3_wt);
            local_run.updated_at = now;
            let _ = self.db.upsert_local_run(local_run);
            let _ = self.save_at(now);
        }

        // Best-effort start note on every assigned task for human, cross-tool, and multi-task
        // review-train reviewer authorization (`is_registered_reviewer` / `standing_review`).
        let note_targets: Vec<TaskId> =
            if claimed.run.kind == RunKind::Review && !claimed.tasks.is_empty() {
                claimed.tasks.clone()
            } else {
                claimed.task_id.iter().cloned().collect()
            };
        if !note_targets.is_empty()
            && matches!(claimed.run.kind, RunKind::Worker | RunKind::Review)
            && let Ok(dispatch_agent) = self.ensure_dispatch_registered().await
        {
            let link = if let Some(host) = self
                .interactive_host
                .as_ref()
                .filter(|h| h.kind() == handle.runner)
            {
                match host.session_link(&handle.native_id).await {
                    Ok(Some(link)) => link,
                    _ => format!("thread {}", handle.native_id),
                }
            } else {
                format!("{} run {}", handle.runner, handle.native_id)
            };
            let text = match claimed.run.kind {
                RunKind::Worker => {
                    let branch_part = branch
                        .as_ref()
                        .map(|b| format!(" on branch {b}"))
                        .unwrap_or_default();
                    format!("{WORKER_NOTE_PREFIX}{branch_part}: {link}")
                }
                RunKind::Review => {
                    if after_merge_review {
                        format!(
                            "{} {link} (after-merge) (agent {agent_id})",
                            judges::JUDGE_NOTE
                        )
                    } else {
                        format!("{} {link} (agent {agent_id})", judges::JUDGE_NOTE)
                    }
                }
                _ => String::new(),
            };
            if !text.is_empty() {
                let agent_client = self.client().with_agent(Some(dispatch_agent.clone()));
                let mut any_noted = false;
                for tid in &note_targets {
                    if add_note(
                        &agent_client,
                        tid,
                        &dispatch_agent,
                        NoteKind::Note,
                        text.clone(),
                    )
                    .await
                    .is_ok()
                    {
                        any_noted = true;
                    }
                }
                if any_noted && let Some(entry) = self.state.managed_runs.get_mut(run_id) {
                    entry.noted = true;
                }
            }
        }
        tracing::info!(
            "pull-started {} run {run_id} ({}:{}) on {}",
            run_kind_str(claimed.run.kind),
            handle.runner,
            handle.native_id,
            claimed.board
        );
        Ok((ClaimedExecution::default(), git_verified))
    }

    /// Verifies that `workdir` exists as a directory (and, for daemon-managed git worktrees,
    /// still contains its `.git` metadata) before launching an agent session.
    ///
    /// On failure, writes a Trail Rule drop record (`missing_worktree_before_spawn`) before
    /// returning an error so the caller cleans up and fails/retries dispatch cleanly without
    /// launching a broken empty-cwd session.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn verify_run_workdir_before_spawn(
        &self,
        board: &BoardSlug,
        task_id: Option<&TaskId>,
        run_id: Option<&RunId>,
        kind: &str,
        runner_kind: &str,
        workdir: &Path,
        worktree_id: Option<&str>,
        branch: Option<&str>,
        stage: &str,
        now: Timestamp,
    ) -> Result<()> {
        let check = if worktree_id.is_some() {
            crate::worktree::verify_worktree_dir(workdir)
        } else {
            crate::worktree::verify_workdir_exists(workdir)
        };
        if let Err(err) = check {
            let error_msg = format!("{err:#}");
            let cause = format!(
                "refusing to launch {kind} session ({runner_kind}) at {stage}: {error_msg}"
            );
            self.record_drop(
                "missing_worktree_before_spawn",
                Some(board),
                task_id,
                None,
                &cause,
                serde_json::json!({
                    "run_id": run_id,
                    "kind": kind,
                    "runner": runner_kind,
                    "stage": stage,
                    "workdir": workdir,
                    "worktree_id": worktree_id,
                    "branch": branch,
                    "error": error_msg,
                }),
                now,
            );
            tracing::warn!("{board}: {cause}");
            anyhow::bail!("{cause}");
        }
        Ok(())
    }

    pub(super) async fn cancel_and_maybe_cleanup_after_spawn(
        &mut self,
        runner: &dyn Runner,
        handle: &RunHandle,
        worktree_id: Option<&str>,
        claimed: &ClaimedRun,
        reason: &str,
        now: Timestamp,
    ) {
        match runner.cancel(handle, reason).await {
            Ok(()) => {
                self.invalidate_interactive_running_cache();
                if let Some(wt_id) = worktree_id {
                    self.cleanup_worktree(wt_id, now).await;
                }
            }
            Err(cancel_err) => {
                tracing::warn!(
                    "post-spawn cancel of {} ({}) failed ({cancel_err:#}); preserving worktree {:?} so the live agent is not disrupted",
                    claimed.run.id,
                    handle.native_id,
                    worktree_id
                );
                self.record_drop(
                    "pull_post_spawn_cancel_failed",
                    Some(&claimed.board),
                    claimed.task_id.as_ref(),
                    handle.agent_id.as_ref(),
                    &format!(
                        "could not cancel spawned {} session {} after {reason}: {cancel_err:#}; worktree preserved",
                        handle.runner, handle.native_id
                    ),
                    serde_json::json!({
                        "run_id": claimed.run.id,
                        "native_id": handle.native_id,
                        "worktree_id": worktree_id,
                        "reason": reason,
                    }),
                    now,
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn prepare_worker_worktree(
        &self,
        board: &Board,
        detail: Option<&board_proto::TaskDetail>,
        task_id: &TaskId,
        current_run_id: Option<&RunId>,
        project: &Path,
        base_branch: Option<&str>,
        now: Timestamp,
    ) -> Result<Option<PreparedWorkerWorktree>> {
        use crate::worktree::{WorkerBase, WorkerTarget};
        if !crate::worktree::is_repo_top(project).await? {
            return Ok(None);
        }
        enum OwnedTarget {
            PullRequest(String),
            TaskBranches(Vec<String>),
            None,
        }
        let no_code = detail.is_some_and(|d| judges::noted_pr_none(d, &board.repos));

        // Only query prior managed worker runs when the task already has prior run/claim
        // history or dispatcher notes, keeping clean first-run tasks at zero extra API calls.
        let has_prior_activity = detail.is_some_and(|d| {
            d.history.iter().any(|e| {
                matches!(
                    e.event_type,
                    EventType::RunCreated
                        | EventType::RunUpdated
                        | EventType::RunOrphaned
                        | EventType::RunCancelled
                        | EventType::TaskClaimed
                )
            }) || d.notes.iter().any(|n| {
                n.agent.source() == AgentSource::Dispatch
                    && (n.text.starts_with(WORKER_NOTE_PREFIX)
                        || n.text.starts_with(FORCED_SHUTDOWN_TRAIL_PREFIX))
            })
        });
        let (prior_run_branches, prior_run_summary) = if !no_code && has_prior_activity {
            self.prior_interrupted_worker_runs(task_id, current_run_id)
                .await
        } else {
            (Vec::new(), None)
        };

        let mut resolved_open_pr: Option<crate::gh::PullRequest> = None;
        let owned_target = match detail {
            Some(detail) => {
                let pr_candidates = if no_code {
                    Vec::new()
                } else {
                    judges::noted_pr_candidates(detail, &board.repos)
                };
                let resolved_pr = if pr_candidates.is_empty() {
                    judges::ResolvedTaskPr::None
                } else {
                    judges::resolve_task_pr(&*self.gh, project, task_id, &pr_candidates).await
                };
                match resolved_pr {
                    judges::ResolvedTaskPr::Found {
                        url: pr_url,
                        pr: view,
                    } => {
                        if view.state == PrState::Open
                            && !view.cross_repository
                            && crate::worktree::valid_branch_name(&view.head_ref)
                        {
                            let head_ref = view.head_ref.clone();
                            resolved_open_pr = Some(view);
                            OwnedTarget::PullRequest(head_ref)
                        } else {
                            tracing::debug!(
                                "{task_id}: ignoring PR {pr_url} for worker base \
                                 (state={:?}, cross_repository={}, head_ref={:?})",
                                view.state,
                                view.cross_repository,
                                view.head_ref
                            );
                            OwnedTarget::None
                        }
                    }
                    judges::ResolvedTaskPr::ReadError { url: pr_url, error } => {
                        tracing::warn!(
                            "{task_id}: reading PR {pr_url} before worker start failed: {error}; \
                             falling back to default base"
                        );
                        OwnedTarget::None
                    }
                    judges::ResolvedTaskPr::None if !no_code => {
                        let mut candidates = Vec::new();
                        let push_unique = |candidates: &mut Vec<String>, branch: String| {
                            if crate::worktree::valid_branch_name(&branch)
                                && !candidates.contains(&branch)
                            {
                                candidates.push(branch);
                            }
                        };
                        for b in &prior_run_branches {
                            push_unique(&mut candidates, b.clone());
                        }
                        match judges::noted_worker_branches(detail) {
                            Some(branches) if !branches.is_empty() => {
                                for b in branches {
                                    push_unique(&mut candidates, b);
                                }
                                push_unique(
                                    &mut candidates,
                                    crate::worktree::worker_branch(task_id),
                                );
                            }
                            Some(_) => {
                                // Newest dispatcher start note ran in-place; only probe
                                // canonical task branch if a prior interrupted run had one.
                                if !candidates.is_empty() {
                                    push_unique(
                                        &mut candidates,
                                        crate::worktree::worker_branch(task_id),
                                    );
                                }
                            }
                            None => {
                                push_unique(
                                    &mut candidates,
                                    crate::worktree::worker_branch(task_id),
                                );
                            }
                        }
                        if candidates.is_empty() {
                            OwnedTarget::None
                        } else {
                            OwnedTarget::TaskBranches(candidates)
                        }
                    }
                    judges::ResolvedTaskPr::None => OwnedTarget::None,
                }
            }
            None => OwnedTarget::TaskBranches(vec![crate::worktree::worker_branch(task_id)]),
        };
        let target = match &owned_target {
            OwnedTarget::PullRequest(head) => WorkerTarget::PullRequest(head),
            OwnedTarget::TaskBranches(branches) => WorkerTarget::TaskBranches(branches),
            OwnedTarget::None => WorkerTarget::None,
        };
        let Some(prepared) = crate::worktree::worker_worktree_with_target(
            project,
            task_id,
            target,
            base_branch,
            now,
        )
        .await?
        else {
            return Ok(None);
        };

        let prior_work = match prepared.source {
            WorkerBase::PullRequest => {
                let prior_branch = prepared
                    .worktree
                    .base
                    .strip_prefix("origin/")
                    .unwrap_or(&prepared.worktree.base);
                prepack::collect_prior_worker_work(
                    project,
                    prior_branch,
                    base_branch,
                    true,
                    resolved_open_pr.as_ref(),
                    prior_run_summary,
                )
                .await
            }
            WorkerBase::TaskBranch => {
                let prior_branch = prepared
                    .worktree
                    .base
                    .strip_prefix("origin/")
                    .unwrap_or(&prepared.worktree.base);
                let discovered_pr = if resolved_open_pr.is_none() {
                    match self.gh.find_open_pr_for_branch(project, prior_branch).await {
                        Ok(Some(pr)) if pr.state == PrState::Open && !pr.cross_repository => {
                            Some(pr)
                        }
                        Ok(_) => None,
                        Err(err) => {
                            tracing::debug!(
                                "{task_id}: looking up open PR for branch {prior_branch}: {err:#}"
                            );
                            None
                        }
                    }
                } else {
                    None
                };
                prepack::collect_prior_worker_work(
                    project,
                    prior_branch,
                    base_branch,
                    true,
                    resolved_open_pr.as_ref().or(discovered_pr.as_ref()),
                    prior_run_summary,
                )
                .await
            }
            WorkerBase::DefaultBase => {
                if let Some(ref pr) = resolved_open_pr {
                    prepack::collect_prior_worker_work(
                        project,
                        &pr.head_ref,
                        base_branch,
                        false,
                        Some(pr),
                        prior_run_summary,
                    )
                    .await
                } else {
                    None
                }
            }
        };

        Ok(Some(PreparedWorkerWorktree {
            worktree: prepared.worktree,
            prior_work,
        }))
    }

    /// Queries prior interrupted/failed managed worker runs (`orphaned`, `preempted`,
    /// `failed`, `cancelled`) for `task_id` so a resumed worker can inspect their branch
    /// and failure/interruption context. Best-effort: returns empty on transient API errors.
    pub(super) async fn prior_interrupted_worker_runs(
        &self,
        task_id: &TaskId,
        current_run_id: Option<&RunId>,
    ) -> (Vec<String>, Option<String>) {
        let runs = match self
            .client()
            .list_runs(&board_proto::RunFilter {
                task: Some(task_id.clone()),
                kind: Some(RunKind::Worker),
                origin: Some(board_proto::RunOrigin::Managed),
                limit: Some(10),
                ..board_proto::RunFilter::default()
            })
            .await
        {
            Ok(runs) => runs,
            Err(err) => {
                tracing::debug!("{task_id}: listing prior worker runs failed: {err:#}");
                return (Vec::new(), None);
            }
        };
        let mut interrupted: Vec<board_proto::Run> = runs
            .into_iter()
            .filter(|r| {
                current_run_id.is_none_or(|cur| &r.id != cur)
                    && matches!(
                        r.state,
                        RunState::Orphaned
                            | RunState::Preempted
                            | RunState::Failed
                            | RunState::Cancelled
                    )
            })
            .collect();
        interrupted.sort_by(|a, b| {
            b.ended_at
                .unwrap_or(b.updated_at)
                .cmp(&a.ended_at.unwrap_or(a.updated_at))
                .then_with(|| b.created_at.cmp(&a.created_at))
        });
        let mut branches = Vec::new();
        for run in &interrupted {
            if let Some(b) = run
                .worktree_branch
                .as_deref()
                .map(str::trim)
                .filter(|b| crate::worktree::valid_branch_name(b))
                && !branches.iter().any(|seen| seen == b)
            {
                branches.push(b.to_owned());
            }
        }
        let summary = interrupted.first().map(|run| {
            let state = run_state_label(run.state);
            match run
                .worktree_branch
                .as_deref()
                .map(str::trim)
                .filter(|b| !b.is_empty())
            {
                Some(b) => format!("{} ({state}) on {}, branch `{b}`", run.id, run.device),
                None => format!("{} ({state}) on {}", run.id, run.device),
            }
        });
        (branches, summary)
    }

    /// Cancels a leased pre-review run on the server without starting an LLM session,
    /// persisting a `pending_terminal_sync` retry row if the PATCH fails transiently.
    pub(super) async fn cancel_pre_review_run(
        &self,
        claimed: &ClaimedRun,
        reason: &str,
        outcome: Option<serde_json::Value>,
        now: Timestamp,
    ) {
        self.finish_pre_review_run(claimed, RunState::Cancelled, reason, outcome, now)
            .await;
    }

    /// Terminates a pre-review run (`Cancelled` or `Succeeded`) on the server without
    /// starting an LLM session, persisting a `pending_terminal_sync` retry row if the PATCH
    /// fails transiently.
    pub(super) async fn finish_pre_review_run(
        &self,
        claimed: &ClaimedRun,
        server_state: RunState,
        reason: &str,
        outcome: Option<serde_json::Value>,
        now: Timestamp,
    ) {
        let run_id = &claimed.run.id;
        let clipped = clip_run_reason(reason);
        let local_state = match server_state {
            RunState::Succeeded => LocalRunState::Finished,
            _ => LocalRunState::Cancelled,
        };
        match self
            .client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(server_state),
                    reason: Some(clipped.clone()),
                    outcome: outcome.clone().map(Some),
                    ..UpdateRun::default()
                },
            )
            .await
        {
            Ok(_) => {
                let _ = self
                    .db
                    .update_local_run_state(run_id.as_str(), local_state, None, now);
            }
            Err(err) if is_terminal_patch_settled(&err) => {
                let _ = self
                    .db
                    .update_local_run_state(run_id.as_str(), local_state, None, now);
            }
            Err(err) => {
                tracing::warn!(
                    "finishing pre-review run {run_id} ({server_state:?}) on server: {err:#}; keeping local_runs row active for retry"
                );
                self.defer_local_run_terminal_sync(
                    run_id,
                    &PendingTerminalSync {
                        server_state,
                        local_state,
                        reason: Some(clipped),
                        outcome,
                    },
                    true,
                    Some(local_run_from_claimed(claimed, LocalRunState::Intent, now)),
                    now,
                );
            }
        }
        let _ = self.db.remove_resource(&format!("run:{run_id}"));
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn try_patch_id_review_carryover(
        &mut self,
        claimed: &ClaimedRun,
        detail: &board_proto::TaskDetail,
        review_runs: &[board_proto::Run],
        board_repos: &[String],
        pr: Option<&crate::gh::PullRequest>,
        project: &Path,
        now: Timestamp,
    ) -> Result<bool> {
        let run_id = &claimed.run.id;
        let dispatch_agent = self.dispatch_agent();
        let evidence = match judges::evaluate_patch_id_review_carryover(
            detail,
            review_runs,
            board_repos,
            pr,
            project,
            &dispatch_agent,
        )
        .await
        {
            judges::PatchIdCarryoverDecision::CarryForward(ev) => ev,
            judges::PatchIdCarryoverDecision::Skip(why) => {
                tracing::debug!(
                    "{}: patch-id review carryover skipped ({why})",
                    detail.task.id
                );
                return Ok(false);
            }
        };
        let dispatch_agent = self.ensure_dispatch_registered().await?;
        self.client()
            .update_run(
                run_id,
                &UpdateRun {
                    state: Some(RunState::Running),
                    agent_id: Some(Some(dispatch_agent.clone())),
                    lease_ttl_secs: Some(RUN_LEASE_TTL_SECS_DEFAULT),
                    ..UpdateRun::default()
                },
            )
            .await
            .with_context(|| {
                format!(
                    "marking review run {run_id} running with {dispatch_agent} for patch-id review carryover"
                )
            })?;
        let agent_client = self.client().with_agent(Some(dispatch_agent.clone()));
        let recorded = match judges::record_patch_id_review_carryover(
            &dispatch_agent,
            &agent_client,
            detail,
            &evidence,
            Some(run_id),
        )
        .await
        {
            Ok(recorded) => recorded,
            Err(err) => {
                let reason = clip_run_reason(&format!(
                    "patch-id review carryover failed writing decision note: {err:#}"
                ));
                self.cancel_pre_review_run(
                    claimed,
                    &reason,
                    Some(serde_json::json!({
                        "status": "patch_id_carryover_note_write_failed",
                        "skipped_llm": true,
                    })),
                    now,
                )
                .await;
                return Err(err);
            }
        };
        let short_old: String = evidence.old_head.chars().take(12).collect();
        let short_new: String = evidence.new_head.chars().take(12).collect();
        let outcome = serde_json::json!({
            "status": if recorded {
                "patch_id_review_carryover"
            } else {
                "noop"
            },
            "pr_url": evidence.pr_url,
            "prior_pass_note_id": evidence.prior_pass_note_id,
            "old_head": evidence.old_head,
            "head_oid": evidence.new_head,
            "patch_id": evidence.patch_id,
            "merge_commits": evidence.merge_commits,
            "preserved_after_merge": evidence.after_merge,
            "passed_checks": evidence.passed_checks,
            "skipped_llm": true,
        });
        if recorded {
            let reason = clip_run_reason(&format!(
                "carried forward review: pass #{} at $0 via identical patch-id {} ({short_old} -> {short_new}, {} clean base merge(s))",
                evidence.prior_pass_note_id, evidence.patch_id, evidence.merge_commits,
            ));
            self.finish_pre_review_run(claimed, RunState::Succeeded, &reason, Some(outcome), now)
                .await;
        } else {
            let reason = clip_run_reason(&format!(
                "patch-id review carryover skipped: {} was no longer in review",
                detail.task.id
            ));
            self.cancel_pre_review_run(claimed, &reason, Some(outcome), now)
                .await;
        }
        Ok(true)
    }

    pub(super) async fn prepare_claimed_review_worktree(
        &self,
        board: &Board,
        detail: &board_proto::TaskDetail,
        repo_key: Option<&str>,
        project: &Path,
        now: Timestamp,
    ) -> Result<ReviewPrep> {
        use crate::worktree::{ReviewBase, ReviewTarget};
        let task = &detail.task.id;
        let no_code = judges::noted_pr_none(detail, &board.repos);
        let (has_pr, pr_ref, pr_view, fallback_reason) = if no_code {
            (
                false,
                None,
                None,
                Some("task notes declare pr: none".to_owned()),
            )
        } else {
            let pr_candidates = judges::noted_pr_candidates(detail, &board.repos);
            match judges::resolve_task_pr(&*self.gh, project, task, &pr_candidates).await {
                // Deterministic $0 pre-review gate on open PRs:
                // 1. Explicit CONFLICTING/DIRTY -> bounce to open for conflict rework.
                // 2. Checks::Failed -> bounce to open with Trail Rule note naming failed
                //    checks and headRefOid (evaluated before MergeState::Behind so red CI
                //    bounces immediately instead of looping on update-branch; billing-skipped
                //    Actions jobs are already filtered out of `pr.checks` in `gh.rs`).
                // 3. Explicit BEHIND -> call `gh pr update-branch` deterministically
                //    (bouncing on conflict, else deferring for fresh CI).
                // 4. Checks::Pending within bounded CI wait cap -> defer without LLM.
                judges::ResolvedTaskPr::Found { url, pr } if pr.state == PrState::Open => {
                    if pr.merge_state == crate::gh::MergeState::Conflict {
                        return Ok(ReviewPrep::ConflictingPr {
                            url,
                            pr: Box::new(pr),
                        });
                    }
                    if let crate::gh::Checks::Failed(ref failed_checks) = pr.checks {
                        if pr.only_billing_refused_failures() {
                            let cap = self.ctx.config.review_ci_wait();
                            let anchor = judges::review_ci_wait_anchor(detail, cap);
                            if judges::within_ci_wait(anchor, now, cap) {
                                return Ok(ReviewPrep::WaitForCi {
                                    url,
                                    pr: Box::new(pr),
                                    wait_until: anchor + cap,
                                });
                            }
                            tracing::info!(
                                "{task}: billing-refused CI wait cap ({}s from {}) expired for {url}; proceeding without spurious CI bounce",
                                cap.num_seconds(),
                                anchor.to_rfc3339()
                            );
                        } else {
                            let failed_checks = failed_checks.clone();
                            return Ok(ReviewPrep::FailedChecks {
                                url,
                                pr: Box::new(pr),
                                failed_checks,
                            });
                        }
                    }
                    if pr.merge_state == crate::gh::MergeState::Behind {
                        match self.gh.update_branch(project, &url).await {
                            Ok(crate::gh::Updated::Done) => {
                                return Ok(ReviewPrep::BranchUpdated {
                                    url,
                                    pr: Box::new(pr),
                                });
                            }
                            Ok(crate::gh::Updated::Conflict) => {
                                return Ok(ReviewPrep::ConflictingPr {
                                    url,
                                    pr: Box::new(pr),
                                });
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "{task}: gh pr update-branch failed for behind PR {url}: {err:#}; continuing pre-review checks"
                                );
                            }
                        }
                    }
                    if pr.checks == crate::gh::Checks::Pending {
                        let cap = self.ctx.config.review_ci_wait();
                        let anchor = judges::review_ci_wait_anchor(detail, cap);
                        if judges::within_ci_wait(anchor, now, cap) {
                            return Ok(ReviewPrep::WaitForCi {
                                url,
                                pr: Box::new(pr),
                                wait_until: anchor + cap,
                            });
                        }
                        tracing::info!(
                            "{task}: pending CI wait cap ({}s from {}) expired for {url}; proceeding with LLM review",
                            cap.num_seconds(),
                            anchor.to_rfc3339()
                        );
                    }
                    if !pr.cross_repository {
                        if !pr.head_ref.is_empty() {
                            let ref_name = pr.head_ref.clone();
                            (true, Some(ref_name), Some(pr), None)
                        } else {
                            (
                                true,
                                None,
                                Some(pr),
                                Some(format!("pull request {url} has no head branch")),
                            )
                        }
                    } else {
                        (
                            true,
                            None,
                            Some(pr),
                            Some(format!(
                                "pull request {url} is from a fork and not on origin"
                            )),
                        )
                    }
                }
                judges::ResolvedTaskPr::Found { url, pr } => {
                    if pr.state == PrState::Merged {
                        if !pr.base_ref.is_empty() {
                            let ref_name = pr.base_ref.clone();
                            (true, Some(ref_name), Some(pr), None)
                        } else {
                            (
                                true,
                                None,
                                Some(pr),
                                Some(format!("merged pull request {url} has no base branch")),
                            )
                        }
                    } else if !pr.cross_repository {
                        if !pr.head_ref.is_empty() {
                            let ref_name = pr.head_ref.clone();
                            (true, Some(ref_name), Some(pr), None)
                        } else {
                            (
                                true,
                                None,
                                Some(pr),
                                Some(format!("pull request {url} has no head branch")),
                            )
                        }
                    } else {
                        (
                            true,
                            None,
                            Some(pr),
                            Some(format!(
                                "pull request {url} is from a fork and not on origin"
                            )),
                        )
                    }
                }
                judges::ResolvedTaskPr::ReadError { url, error } => {
                    (true, None, None, Some(format!("reading {url}: {error}")))
                }
                judges::ResolvedTaskPr::None => (false, None, None, None),
            }
        };
        let worker_branch = if !has_pr && !no_code {
            match judges::noted_worker_branch(detail) {
                Some(branch) => branch,
                None => Some(crate::worktree::worker_branch(task)),
            }
        } else {
            None
        };
        let target = if let Some(branch) = pr_ref.as_deref() {
            ReviewTarget::PullRequest(branch)
        } else if !has_pr && !no_code {
            match worker_branch.as_deref() {
                Some(branch) => ReviewTarget::TaskBranch(branch),
                None => ReviewTarget::None,
            }
        } else {
            ReviewTarget::None
        };
        let base_branch = self.ctx.config.base_branch(&board.slug, repo_key);
        let prepared =
            crate::worktree::review_worktree_with_base(project, task, target, base_branch, now)
                .await
                .context("preparing review judge worktree")?;
        let pr_view = pr_view.map(Box::new);
        Ok(match prepared {
            None => ReviewPrep::Ready(None, None, pr_view),
            Some(prepared) => match prepared.source {
                ReviewBase::PullRequest => {
                    ReviewPrep::Ready(Some(prepared.worktree), None, pr_view)
                }
                ReviewBase::TaskBranch => {
                    let note = crate::brief::review_task_branch_note(&prepared.worktree.base);
                    ReviewPrep::Ready(Some(prepared.worktree), Some(note), pr_view)
                }
                ReviewBase::DefaultBase => {
                    let parked_at = judges::parked_in_review_at(detail);
                    let round_start = judges::review_round_started_at(detail);
                    if !no_code
                        && !has_pr
                        && !judges::has_rereview_void_since(detail, round_start)
                        && judges::within_pr_wait(parked_at, now)
                    {
                        return Ok(ReviewPrep::WaitForPr(parked_at + judges::REVIEW_PR_WAIT));
                    }
                    let reason = prepared
                        .fetch_error
                        .or(fallback_reason)
                        .unwrap_or_else(|| "no PR or worker branch resolved".to_owned());
                    tracing::warn!(
                        "review of {task}: {reason}; starting from {}",
                        prepared.worktree.base
                    );
                    let note =
                        crate::brief::review_default_base_note(&prepared.worktree.base, no_code);
                    ReviewPrep::Ready(Some(prepared.worktree), Some(note), pr_view)
                }
            },
        })
    }
}
