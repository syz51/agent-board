//! Worktree cleanup, empty-worker deferral, and build-cache seeding/stashing.

use super::*;

fn interactive_host_label(host: &dyn InteractiveHost) -> String {
    if host.kind() == "t3" {
        "T3 thread".to_owned()
    } else {
        format!("{} session", host.kind())
    }
}

impl Daemon {
    /// Resolves an attached non-noop [`InteractiveHost`] matching `kind`, checking primary
    /// `self.interactive_host` first and then `self.extra_interactive_hosts`.
    fn attached_interactive_host_by_kind(&self, kind: &str) -> Option<Arc<dyn InteractiveHost>> {
        if kind == "none" {
            return None;
        }
        self.interactive_host
            .as_ref()
            .filter(|h| h.kind() == kind)
            .or_else(|| {
                self.extra_interactive_hosts
                    .iter()
                    .find(|h| h.kind() == kind)
            })
            .cloned()
    }

    async fn cached_task_detail<'a>(
        &self,
        task_id: &TaskId,
        cache: &'a mut Option<Result<board_proto::TaskDetail, String>>,
    ) -> &'a Result<board_proto::TaskDetail, String> {
        if cache.is_none() {
            *cache = Some(
                self.client()
                    .task(task_id)
                    .await
                    .map_err(|err| format!("{err:#}")),
            );
        }
        cache.as_ref().expect("populated above")
    }
    /// Safely cleans up a daemon-managed worktree once its run has ended, logging errors
    /// without failing the reconcile.
    pub(super) async fn cleanup_worktree(&self, worktree_id: &str, now: Timestamp) {
        if let Err(err) = self.worktrees.cleanup(worktree_id, now).await {
            tracing::warn!("cleaning up worktree {worktree_id}: {err:#}");
        }
    }

    /// Handles worktree cleanup when a pull-claimed [`ManagedRun`] finishes.
    ///
    /// When a `Worker` run ends leaving its task `open` (unowned) or failed/cancelled/orphaned
    /// without owning the task, runs the empty worker worktree + local `task/*` branch
    /// cleanup (for both daemon-managed and T3-created worktrees). All other ended runs keep
    /// the standard build-cache stash + daemon-managed worktree directory cleanup.
    pub(super) async fn finalize_ended_managed_run_worktree(
        &mut self,
        run: &ManagedRun,
        observed_workdir: Option<&Path>,
        final_server_state: Option<RunState>,
        now: Timestamp,
    ) {
        let mut fetched_detail: Option<board_proto::TaskDetail> = None;
        let mut task_fetch_attempted = false;
        if run.kind == RunKind::Worker
            && let Some(task_id) = run.task_id.as_ref()
            && let Some(branch) = run.branch.as_deref()
        {
            task_fetch_attempted = true;
            match self.client().task(task_id).await {
                Ok(detail) => {
                    let left_open =
                        detail.task.status == TaskStatus::Open && detail.task.owner.is_none();
                    let ended_unclaimed = matches!(
                        final_server_state,
                        Some(RunState::Failed | RunState::Cancelled | RunState::Orphaned)
                    ) && detail.task.owner.as_ref() != run.agent_id.as_ref()
                        && matches!(detail.task.status, TaskStatus::Open | TaskStatus::Doing);
                    if left_open || ended_unclaimed {
                        let lease_repos = board_proto::lease_repos_from_history(&detail.history);
                        if let Some(project) = self
                            .resolve_project_for_empty_worker(
                                &run.board,
                                run.repo.as_deref(),
                                run.project.as_deref(),
                                Some(&detail.task),
                                &lease_repos,
                                run.worktree_id.as_deref(),
                            )
                            .await
                        {
                            let wt_path = observed_workdir
                                .filter(|p| !crate::worktree::same_path_paths(p, &project))
                                .map(Path::to_path_buf)
                                .or_else(|| {
                                    run.worktree_path
                                        .as_deref()
                                        .filter(|p| !crate::worktree::same_path_paths(p, &project))
                                        .map(Path::to_path_buf)
                                });
                            let base = self
                                .base_branch_for_empty_worker(
                                    &run.board,
                                    run.repo.as_deref(),
                                    &detail.task,
                                    &lease_repos,
                                )
                                .await;
                            let entry = PendingEmptyWorktreeCleanup {
                                board: run.board.clone(),
                                task: task_id.clone(),
                                project,
                                branch: branch.to_owned(),
                                base,
                                worktree_id: run.worktree_id.clone(),
                                worktree_path: wt_path,
                                thread: run.native_id.clone(),
                                runner: Some(run.runner.clone()),
                                kept_noted: false,
                                queued_at: now,
                            };
                            self.cleanup_or_defer_empty_worker_worktree(entry, None, now)
                                .await;
                            return;
                        }
                    }
                    fetched_detail = Some(detail);
                }
                Err(err) => {
                    tracing::warn!(
                        "reading task {task_id} after worker run {} ended ({err:#}); falling back to standard worktree cleanup",
                        run.run_id
                    );
                }
            }
        }

        let clean_completion = !matches!(
            final_server_state,
            Some(RunState::Failed | RunState::Cancelled | RunState::Orphaned)
        );
        if let Some(wt_id) = run.worktree_id.as_deref() {
            if matches!(run.kind, RunKind::Worker | RunKind::Review) {
                let stash_tasks: Vec<TaskId> = if run.tasks.is_empty() {
                    run.task_id.iter().cloned().collect()
                } else {
                    run.tasks.clone()
                };
                self.stash_build_cache_before_cleanup_with_baseline(
                    wt_id,
                    &stash_tasks,
                    run_kind_str(run.kind),
                    run.run_id.as_str(),
                    clean_completion,
                    now,
                )
                .await;
            }
            self.cleanup_worktree(wt_id, now).await;
        } else if clean_completion
            && matches!(run.kind, RunKind::Worker | RunKind::Review)
            && (observed_workdir.is_some() || run.worktree_path.is_some())
        {
            if run.project.is_none()
                && run.repo.is_none()
                && fetched_detail.is_none()
                && !task_fetch_attempted
                && let Some(task_id) = run.task_id.as_ref().or_else(|| run.tasks.first())
            {
                match self.client().task(task_id).await {
                    Ok(detail) => fetched_detail = Some(detail),
                    Err(err) => {
                        tracing::warn!(
                            "reading task {task_id} for {} run {} baseline refresh ({err:#}); falling back to board repo resolution",
                            run_kind_str(run.kind),
                            run.run_id
                        );
                    }
                }
            }
            let lease_repos = fetched_detail
                .as_ref()
                .map(|d| board_proto::lease_repos_from_history(&d.history))
                .unwrap_or_default();
            if let Some((repo_key, project)) = self
                .resolve_repo_and_project_for_run(
                    &run.board,
                    run.repo.as_deref(),
                    run.project.as_deref(),
                    fetched_detail.as_ref().map(|d| &d.task),
                    &lease_repos,
                )
                .await
            {
                let t3_wt = observed_workdir
                    .filter(|p| !crate::worktree::same_path_paths(p, &project))
                    .map(Path::to_path_buf)
                    .or_else(|| {
                        run.worktree_path
                            .as_deref()
                            .filter(|p| !crate::worktree::same_path_paths(p, &project))
                            .map(Path::to_path_buf)
                    });
                if let Some(wt_path) = t3_wt {
                    let target_dir = wt_path.join("target");
                    if target_dir.is_dir() && self.worktrees.worktree_is_git_clean(&wt_path).await {
                        let slug = crate::worktree::repo_slug(repo_key.as_deref(), &project);
                        let _ = self
                            .worktrees
                            .refresh_baseline_build_cache(
                                &slug,
                                &target_dir,
                                run_kind_str(run.kind),
                                run.run_id.as_str(),
                                run.task_id.as_ref().or_else(|| run.tasks.first()),
                                now,
                            )
                            .await;
                    }
                }
            }
        }
    }

    pub(super) async fn resolve_repo_and_project_for_run(
        &self,
        board_slug: &BoardSlug,
        explicit_repo: Option<&str>,
        explicit_project: Option<&Path>,
        task: Option<&Task>,
        lease_repos: &[String],
    ) -> Option<(Option<String>, PathBuf)> {
        if let Some(project) = explicit_project {
            return Some((explicit_repo.map(ToOwned::to_owned), project.to_path_buf()));
        }
        if let Some(repo) = explicit_repo
            && let Some(found) = lookup_project_repo(&self.ctx.config, repo)
        {
            return Some(found);
        }
        if let Some(board) = self.boards.get(board_slug)
            && let Some(found) =
                self.project_for_run_target(board, explicit_repo, task, lease_repos)
        {
            return Some(found);
        }
        if let Some(repo) = task.and_then(|t| t.repo.as_deref())
            && let Some(found) = lookup_project_repo(&self.ctx.config, repo)
        {
            return Some(found);
        }
        if let Ok(board) = self.client().board(board_slug).await
            && let Some(found) =
                self.project_for_run_target(&board, explicit_repo, task, lease_repos)
        {
            return Some(found);
        }
        None
    }

    pub(super) async fn resolve_project_for_empty_worker(
        &self,
        board_slug: &BoardSlug,
        explicit_repo: Option<&str>,
        explicit_project: Option<&Path>,
        task: Option<&Task>,
        lease_repos: &[String],
        worktree_id: Option<&str>,
    ) -> Option<PathBuf> {
        if let Some(wt_id) = worktree_id
            && let Ok(Some(record)) = self.worktrees.store().get(wt_id)
        {
            return Some(record.repo_root);
        }
        self.resolve_repo_and_project_for_run(
            board_slug,
            explicit_repo,
            explicit_project,
            task,
            lease_repos,
        )
        .await
        .map(|(_, project)| project)
    }

    pub(super) async fn base_branch_for_empty_worker(
        &self,
        board_slug: &BoardSlug,
        explicit_repo: Option<&str>,
        task: &Task,
        lease_repos: &[String],
    ) -> Option<String> {
        let fetched_board;
        let repo_key = if let Some(repo) = explicit_repo.or(task.repo.as_deref()) {
            let board_repos = self
                .boards
                .get(board_slug)
                .map(|b| b.repos.as_slice())
                .unwrap_or(&[]);
            Some(
                board_proto::canonicalize_task_repo(repo, board_repos)
                    .unwrap_or_else(|| repo.to_owned()),
            )
        } else {
            let board_repos = if let Some(board) = self.boards.get(board_slug) {
                board.repos.as_slice()
            } else if let Ok(board) = self.client().board(board_slug).await {
                fetched_board = board;
                fetched_board.repos.as_slice()
            } else {
                &[]
            };
            board_proto::resolve_task_repo(
                None,
                board_repos,
                &task.title,
                &task.body,
                &task.acceptance,
                lease_repos,
            )
            .map(std::borrow::Cow::into_owned)
        };
        self.ctx
            .config
            .base_branch(board_slug, repo_key.as_deref())
            .map(ToOwned::to_owned)
    }

    /// Attempts to remove an empty worker worktree and delete its local `task/*` branch once
    /// its thread is no longer running and no other live thread uses it.
    ///
    /// - When the worker's own thread is still running, keeps the worktree, records a board
    ///   note once, and queues `entry` in [`WatchState::pending_empty_worktrees`] so a later
    ///   reconcile removes it once that thread finishes.
    /// - When another live thread uses the worktree, the worktree is dirty, the branch has
    ///   unpushed commits ahead of `origin`, or removal fails, keeps both intact, records a
    ///   Trail Rule event and a board note stating why, and never fails reconcile.
    pub(super) async fn cleanup_or_defer_empty_worker_worktree(
        &mut self,
        mut entry: PendingEmptyWorktreeCleanup,
        note_agent: Option<&AgentId>,
        now: Timestamp,
    ) {
        // Resolve the worktree path upfront so live-thread comparison checks the real path
        // even for T3-created worktrees whose path was not known at spawn time.
        let mut resolved_wt_path = if let Some(wt_id) = entry.worktree_id.as_deref()
            && let Ok(Some(rec)) = self.worktrees.store().get(wt_id)
        {
            Some(rec.path)
        } else {
            entry
                .worktree_path
                .clone()
                .filter(|p| !crate::worktree::same_path_paths(p, &entry.project))
        };

        // Check if another active worker, judge, or managed run in this daemon already owns
        // this worktree or branch.
        let active_in_daemon = self.is_worktree_or_branch_active_in_daemon(
            &entry.board,
            &entry.branch,
            entry.worktree_id.as_deref(),
            resolved_wt_path.as_deref(),
        );
        if active_in_daemon {
            let reason = format!(
                "kept worker worktree and branch {}: another active daemon run uses it",
                entry.branch
            );
            if let Some(wt_id) = entry.worktree_id.as_deref() {
                let _ = self.worktrees.mark_kept(wt_id, &reason, now);
            } else {
                let _ = state::append_worktree_event(
                    &self.ctx.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "empty_worker_cleanup_kept_live_thread",
                        "repo_root": entry.project,
                        "path": resolved_wt_path,
                        "branch": entry.branch,
                        "reason": reason,
                    }),
                );
            }
            if !entry.kept_noted {
                self.record_empty_worktree_note(&entry.task, note_agent, reason)
                    .await;
            }
            return;
        }

        // Check the worker's own interactive host session first (which also discovers its `worktreePath`).
        let mut own_thread_running = false;
        let worker_runner = entry.runner.as_deref().unwrap_or("t3");
        let worker_host = self.attached_interactive_host_by_kind(worker_runner);
        if let Some(host) = worker_host.as_ref()
            && let Some(tid) = entry.thread.as_deref()
        {
            let host_label = interactive_host_label(host.as_ref());
            match tokio::time::timeout(self.timing.thread_check, host.session_info(tid)).await {
                Ok(Ok(Some(info))) => {
                    if resolved_wt_path.is_none()
                        && let Some(wt) = info.worktree
                        && !crate::worktree::same_path_paths(&wt, &entry.project)
                    {
                        resolved_wt_path = Some(wt);
                    }
                    if info.busy {
                        own_thread_running = true;
                    }
                }
                Ok(Ok(None)) => {}
                Ok(Err(err)) => {
                    let reason = format!(
                        "kept worker worktree and branch {}: could not check worker {host_label} {tid}: {err:#}",
                        entry.branch
                    );
                    self.record_kept_empty_worktree_event(
                        &entry,
                        resolved_wt_path.as_deref(),
                        "empty_worker_cleanup_failed",
                        &reason,
                        now,
                    );
                    if !entry.kept_noted {
                        self.record_empty_worktree_note(&entry.task, note_agent, reason)
                            .await;
                    }
                    return;
                }
                Err(_) => {
                    let reason = format!(
                        "kept worker worktree and branch {}: timed out checking worker {host_label} {tid}",
                        entry.branch
                    );
                    self.record_kept_empty_worktree_event(
                        &entry,
                        resolved_wt_path.as_deref(),
                        "empty_worker_cleanup_failed",
                        &reason,
                        now,
                    );
                    if !entry.kept_noted {
                        self.record_empty_worktree_note(&entry.task, note_agent, reason)
                            .await;
                    }
                    return;
                }
            }
        }

        if resolved_wt_path.is_none() {
            match crate::worktree::find_worktree_for_branch(&entry.project, &entry.branch).await {
                Ok(found) => resolved_wt_path = found,
                Err(err) => {
                    let reason = format!(
                        "could not remove empty worker worktree for branch {}: listing git worktrees failed ({err:#}); kept intact",
                        entry.branch
                    );
                    self.record_kept_empty_worktree_event(
                        &entry,
                        None,
                        "empty_worker_cleanup_failed",
                        &reason,
                        now,
                    );
                    if !entry.kept_noted {
                        self.record_empty_worktree_note(&entry.task, note_agent, reason)
                            .await;
                    }
                    return;
                }
            }
        }
        entry.worktree_path = resolved_wt_path.clone();

        // Check live sessions across all attached non-noop interactive hosts (primary +
        // `extra_interactive_hosts`).
        // - Runner-backed hosts (`is_worker_host || self.runners.get(h.kind()).is_some()`)
        //   always query `running_sessions` and fail closed on listing errors.
        // - Non-runner desktop hosts (e.g. `OrcaHost` or a non-runner `T3Host` on an ACP
        //   device) inspect live sessions when `host.is_available().await` is true, verify
        //   idle surfaced owners on that host, and when unavailable or unreadable fail closed
        //   only if the task's current owner belongs to `host.agent_source()` (so ordinary
        //   unowned ACP worktrees still clean up when the desktop app is closed, while
        //   surfaced worktrees are never deleted out from under an interactive session).
        let mut live_other_thread: Option<(String, String)> = None;
        let mut cached_task: Option<Result<board_proto::TaskDetail, String>> = None;
        for host in self.reconcile_interactive_hosts_map().into_values() {
            let is_worker_host = host.kind() == worker_runner;
            let host_is_runner = is_worker_host || self.runners.get(host.kind()).is_some();
            let host_label = interactive_host_label(host.as_ref());
            let host_available = if host_is_runner {
                true
            } else {
                tokio::time::timeout(self.timing.thread_check, host.is_available())
                    .await
                    .unwrap_or(false)
            };

            if host_available {
                match tokio::time::timeout(
                    self.timing.thread_check,
                    host.running_sessions(&entry.project),
                )
                .await
                {
                    Ok(Ok(running_ids)) => {
                        for running_id in running_ids {
                            if is_worker_host
                                && entry.thread.as_deref() == Some(running_id.as_str())
                            {
                                own_thread_running = true;
                                continue;
                            }
                            if let Some(wt_path) = resolved_wt_path.as_deref() {
                                match tokio::time::timeout(
                                    self.timing.thread_check,
                                    host.session_info(&running_id),
                                )
                                .await
                                {
                                    Ok(Ok(Some(info))) => {
                                        if info.worktree.as_deref().is_some_and(|p| {
                                            crate::worktree::same_path_paths(p, wt_path)
                                        }) {
                                            live_other_thread =
                                                Some((host_label.clone(), running_id));
                                            break;
                                        }
                                    }
                                    Ok(Ok(None)) => {}
                                    Ok(Err(err)) => {
                                        let reason = format!(
                                            "kept worker worktree and branch {}: could not inspect live {host_label} {running_id}: {err:#}",
                                            entry.branch
                                        );
                                        self.record_kept_empty_worktree_event(
                                            &entry,
                                            Some(wt_path),
                                            "empty_worker_cleanup_failed",
                                            &reason,
                                            now,
                                        );
                                        if !entry.kept_noted {
                                            self.record_empty_worktree_note(
                                                &entry.task,
                                                note_agent,
                                                reason,
                                            )
                                            .await;
                                        }
                                        return;
                                    }
                                    Err(_) => {
                                        let reason = format!(
                                            "kept worker worktree and branch {}: timed out inspecting live {host_label} {running_id}",
                                            entry.branch
                                        );
                                        self.record_kept_empty_worktree_event(
                                            &entry,
                                            Some(wt_path),
                                            "empty_worker_cleanup_failed",
                                            &reason,
                                            now,
                                        );
                                        if !entry.kept_noted {
                                            self.record_empty_worktree_note(
                                                &entry.task,
                                                note_agent,
                                                reason,
                                            )
                                            .await;
                                        }
                                        return;
                                    }
                                }
                            }
                        }
                    }
                    Ok(Err(err)) => {
                        if host_is_runner {
                            let reason = format!(
                                "kept worker worktree and branch {}: could not list live {host_label}s: {err:#}",
                                entry.branch
                            );
                            self.record_kept_empty_worktree_event(
                                &entry,
                                resolved_wt_path.as_deref(),
                                "empty_worker_cleanup_failed",
                                &reason,
                                now,
                            );
                            if !entry.kept_noted {
                                self.record_empty_worktree_note(&entry.task, note_agent, reason)
                                    .await;
                            }
                            return;
                        }
                        if let Some(reason) = self
                            .fail_closed_if_owned_by_interactive_host(
                                &entry,
                                host.as_ref(),
                                &format!("could not list live {host_label}s: {err:#}"),
                                &mut cached_task,
                            )
                            .await
                        {
                            self.record_kept_empty_worktree_event(
                                &entry,
                                resolved_wt_path.as_deref(),
                                "empty_worker_cleanup_failed",
                                &reason,
                                now,
                            );
                            if !entry.kept_noted {
                                self.record_empty_worktree_note(&entry.task, note_agent, reason)
                                    .await;
                            }
                            return;
                        }
                    }
                    Err(_) => {
                        if host_is_runner {
                            let reason = format!(
                                "kept worker worktree and branch {}: timed out listing live {host_label}s",
                                entry.branch
                            );
                            self.record_kept_empty_worktree_event(
                                &entry,
                                resolved_wt_path.as_deref(),
                                "empty_worker_cleanup_failed",
                                &reason,
                                now,
                            );
                            if !entry.kept_noted {
                                self.record_empty_worktree_note(&entry.task, note_agent, reason)
                                    .await;
                            }
                            return;
                        }
                        if let Some(reason) = self
                            .fail_closed_if_owned_by_interactive_host(
                                &entry,
                                host.as_ref(),
                                &format!("timed out listing live {host_label}s"),
                                &mut cached_task,
                            )
                            .await
                        {
                            self.record_kept_empty_worktree_event(
                                &entry,
                                resolved_wt_path.as_deref(),
                                "empty_worker_cleanup_failed",
                                &reason,
                                now,
                            );
                            if !entry.kept_noted {
                                self.record_empty_worktree_note(&entry.task, note_agent, reason)
                                    .await;
                            }
                            return;
                        }
                    }
                }
            } else if let Some(reason) = self
                .fail_closed_if_owned_by_interactive_host(
                    &entry,
                    host.as_ref(),
                    &format!("interactive host `{}` is unavailable", host.kind()),
                    &mut cached_task,
                )
                .await
            {
                self.record_kept_empty_worktree_event(
                    &entry,
                    resolved_wt_path.as_deref(),
                    "empty_worker_cleanup_failed",
                    &reason,
                    now,
                );
                if !entry.kept_noted {
                    self.record_empty_worktree_note(&entry.task, note_agent, reason)
                        .await;
                }
                return;
            }

            if live_other_thread.is_some() {
                break;
            }

            // Even when no turn is actively running on an available non-runner host, preserve
            // the worktree if the task's current owner is a non-archived session on that host
            // pointing at `resolved_wt_path` (e.g. an idle surfaced Orca or T3 session between
            // turns).
            if !host_is_runner
                && host_available
                && let Some(wt_path) = resolved_wt_path.as_deref()
            {
                let owner = match self.cached_task_detail(&entry.task, &mut cached_task).await {
                    Ok(detail) => detail
                        .task
                        .owner
                        .as_ref()
                        .filter(|o| o.source() == host.agent_source())
                        .cloned(),
                    Err(_) => None,
                };
                if let Some(owner) = owner {
                    let owner_sid = owner.native();
                    match tokio::time::timeout(
                        self.timing.thread_check,
                        host.session_info(owner_sid),
                    )
                    .await
                    {
                        Ok(Ok(Some(info))) => {
                            if !info.archived
                                && info
                                    .worktree
                                    .as_deref()
                                    .is_some_and(|p| crate::worktree::same_path_paths(p, wt_path))
                            {
                                live_other_thread =
                                    Some((host_label.clone(), owner_sid.to_owned()));
                                break;
                            }
                        }
                        Ok(Ok(None)) => {}
                        Ok(Err(err)) => {
                            let reason = format!(
                                "kept worker worktree and branch {}: could not inspect owning {host_label} {owner}: {err:#}",
                                entry.branch
                            );
                            self.record_kept_empty_worktree_event(
                                &entry,
                                Some(wt_path),
                                "empty_worker_cleanup_failed",
                                &reason,
                                now,
                            );
                            if !entry.kept_noted {
                                self.record_empty_worktree_note(&entry.task, note_agent, reason)
                                    .await;
                            }
                            return;
                        }
                        Err(_) => {
                            let reason = format!(
                                "kept worker worktree and branch {}: timed out inspecting owning {host_label} {owner}",
                                entry.branch
                            );
                            self.record_kept_empty_worktree_event(
                                &entry,
                                Some(wt_path),
                                "empty_worker_cleanup_failed",
                                &reason,
                                now,
                            );
                            if !entry.kept_noted {
                                self.record_empty_worktree_note(&entry.task, note_agent, reason)
                                    .await;
                            }
                            return;
                        }
                    }
                }
            }
        }

        if let Some((host_label, other_id)) = live_other_thread {
            let reason = format!(
                "kept worker worktree and branch {}: live {host_label} {other_id} still uses it",
                entry.branch
            );
            self.record_kept_empty_worktree_event(
                &entry,
                resolved_wt_path.as_deref(),
                "empty_worker_cleanup_kept_live_thread",
                &reason,
                now,
            );
            self.record_empty_worktree_note(&entry.task, note_agent, reason)
                .await;
            return;
        }

        if own_thread_running {
            let thread_label = entry.thread.as_deref().unwrap_or("unknown");
            let host_label = worker_host
                .as_deref()
                .map(interactive_host_label)
                .unwrap_or_else(|| "T3 thread".to_owned());
            let reason = format!(
                "kept worker worktree and branch {}: live {host_label} {thread_label} is still running (will clean up once it stops)",
                entry.branch
            );
            if !entry.kept_noted {
                let _ = state::append_worktree_event(
                    &self.ctx.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "empty_worker_cleanup_deferred_live_thread",
                        "id": entry.worktree_id,
                        "repo_root": entry.project,
                        "path": resolved_wt_path,
                        "branch": entry.branch,
                        "thread": entry.thread,
                        "reason": reason,
                    }),
                );
                self.record_empty_worktree_note(&entry.task, note_agent, reason)
                    .await;
                entry.kept_noted = true;
            }
            let duplicate = self.state.pending_empty_worktrees.iter().any(|p| {
                p.task == entry.task
                    && p.branch == entry.branch
                    && p.worktree_path == entry.worktree_path
            });
            if !duplicate {
                self.state.pending_empty_worktrees.push(entry);
            }
            return;
        }

        // Preserve any compiled `target/` into the per-task CoW build cache before removing a
        // daemon-managed worktree (without overwriting the repo baseline from an empty stop).
        if let Some(wt_id) = entry.worktree_id.as_deref() {
            self.stash_build_cache_before_cleanup_with_baseline(
                wt_id,
                std::slice::from_ref(&entry.task),
                "worker",
                wt_id,
                false,
                now,
            )
            .await;
        }

        let req = crate::worktree::EmptyWorkerCleanup {
            repo_root: &entry.project,
            branch: &entry.branch,
            base: entry.base.as_deref(),
            worktree_id: entry.worktree_id.as_deref(),
            worktree_path: resolved_wt_path.as_deref(),
        };
        match self
            .worktrees
            .cleanup_empty_worker_worktree(&req, now)
            .await
        {
            Ok(crate::worktree::EmptyWorkerCleanupOutcome::Removed {
                branch,
                worktree_removed,
                branch_deleted,
                ..
            }) => {
                let note = match (worktree_removed, branch_deleted) {
                    (true, true) => format!(
                        "removed empty worker worktree and deleted local branch {branch} (worker stopped without commits)"
                    ),
                    (false, true) => format!(
                        "deleted unused local branch {branch} (worker stopped without commits; worktree already absent)"
                    ),
                    (true, false) => format!(
                        "removed empty worker worktree for branch {branch} (worker stopped without commits; local branch already absent)"
                    ),
                    (false, false) => return,
                };
                self.record_empty_worktree_note(&entry.task, note_agent, note)
                    .await;
            }
            Ok(crate::worktree::EmptyWorkerCleanupOutcome::AlreadyAbsent { .. }) => {}
            Ok(crate::worktree::EmptyWorkerCleanupOutcome::KeptDirty {
                branch,
                dirty_count,
                ..
            }) => {
                let note = format!(
                    "kept worker worktree and branch {branch}: worktree has {dirty_count} uncommitted or untracked change(s)"
                );
                self.record_empty_worktree_note(&entry.task, note_agent, note)
                    .await;
            }
            Ok(crate::worktree::EmptyWorkerCleanupOutcome::KeptUnpushed {
                branch,
                head_sha,
                unpushed_commits,
                ..
            }) => {
                let short_sha: String = head_sha.chars().take(12).collect();
                let note = format!(
                    "kept worker worktree and branch {branch}: branch has {unpushed_commits} unpushed commit(s) ahead of origin (HEAD {short_sha})"
                );
                self.record_empty_worktree_note(&entry.task, note_agent, note)
                    .await;
            }
            Ok(crate::worktree::EmptyWorkerCleanupOutcome::Failed { branch, error, .. }) => {
                tracing::warn!(
                    "removing empty worker worktree for {} ({branch}): {error}",
                    entry.task
                );
                let note = format!(
                    "could not remove empty worker worktree for branch {branch}: {error}; kept intact"
                );
                self.record_empty_worktree_note(&entry.task, note_agent, note)
                    .await;
            }
            Err(err) => {
                tracing::warn!(
                    "removing empty worker worktree for {} ({}): {err:#}",
                    entry.task,
                    entry.branch
                );
                let note = format!(
                    "could not remove empty worker worktree for branch {}: {err:#}; kept intact",
                    entry.branch
                );
                self.record_empty_worktree_note(&entry.task, note_agent, note)
                    .await;
            }
        }
    }

    pub(super) fn is_worktree_or_branch_active_in_daemon(
        &self,
        board: &BoardSlug,
        branch: &str,
        worktree_id: Option<&str>,
        worktree_path: Option<&Path>,
    ) -> bool {
        let same_wt =
            |other_id: Option<&str>, other_path: Option<&Path>, other_branch: Option<&str>| {
                worktree_id.is_some_and(|id| other_id == Some(id))
                    || (worktree_path.is_some()
                        && other_path.is_some_and(|p| {
                            crate::worktree::same_path_paths(worktree_path.unwrap(), p)
                        }))
                    || other_branch == Some(branch)
            };
        if self.state.workers.iter().any(|(task, w)| {
            task.board() == *board
                && same_wt(
                    w.worktree_id.as_deref(),
                    w.worktree_path.as_deref(),
                    w.branch.as_deref(),
                )
        }) {
            return true;
        }
        if self.state.judges.iter().any(|j| {
            j.board == *board && same_wt(j.worktree_id.as_deref(), j.worktree_path.as_deref(), None)
        }) {
            return true;
        }
        self.state.managed_runs.values().any(|r| {
            r.board == *board
                && same_wt(
                    r.worktree_id.as_deref(),
                    r.worktree_path.as_deref(),
                    r.branch.as_deref(),
                )
        })
    }

    /// Returns a Trail Rule keep reason when a non-runner interactive host is unavailable or
    /// unreadable and `entry.task` is currently owned by a session on `host` (or when task
    /// ownership cannot be read), so surfaced worktrees are never deleted out from under a
    /// live interactive session.
    async fn fail_closed_if_owned_by_interactive_host(
        &self,
        entry: &PendingEmptyWorktreeCleanup,
        host: &dyn InteractiveHost,
        cause: &str,
        cached_task: &mut Option<Result<board_proto::TaskDetail, String>>,
    ) -> Option<String> {
        match self.cached_task_detail(&entry.task, cached_task).await {
            Ok(detail) => {
                let owner = detail.task.owner.as_ref()?;
                if owner.source() == host.agent_source() {
                    Some(format!(
                        "kept worker worktree and branch {}: task is owned by {owner} while {cause}",
                        entry.branch
                    ))
                } else {
                    None
                }
            }
            Err(err) => Some(format!(
                "kept worker worktree and branch {}: could not verify task owner while {cause} ({err})",
                entry.branch
            )),
        }
    }

    pub(super) fn record_kept_empty_worktree_event(
        &self,
        entry: &PendingEmptyWorktreeCleanup,
        worktree_path: Option<&Path>,
        action: &str,
        reason: &str,
        now: Timestamp,
    ) {
        if let Some(wt_id) = entry.worktree_id.as_deref() {
            let _ = self.worktrees.mark_kept(wt_id, reason, now);
        } else {
            let _ = state::append_worktree_event(
                &self.ctx.home,
                &serde_json::json!({
                    "at": now,
                    "action": action,
                    "repo_root": entry.project,
                    "path": worktree_path,
                    "branch": entry.branch,
                    "thread": entry.thread,
                    "reason": reason,
                }),
            );
        }
    }

    pub(super) async fn record_empty_worktree_note(
        &mut self,
        task_id: &TaskId,
        note_agent: Option<&AgentId>,
        text: String,
    ) {
        let agent = match note_agent {
            Some(a) => a.clone(),
            None => match self.ensure_dispatch_registered().await {
                Ok(a) => a,
                Err(err) => {
                    tracing::warn!(
                        "registering dispatcher agent to record empty worktree note on {task_id}: {err:#}"
                    );
                    return;
                }
            },
        };
        let agent_client = self.client().with_agent(Some(agent.clone()));
        if let Err(err) = add_note(&agent_client, task_id, &agent, NoteKind::Note, text).await {
            tracing::warn!("recording empty worktree cleanup note on {task_id}: {err:#}");
        }
    }

    /// Re-checks deferred empty worker worktrees whose own thread was still running when the
    /// worker stopped, removing each once its thread stops (or recording why it was kept).
    pub(super) async fn drain_pending_empty_worktrees(&mut self, now: Timestamp) {
        if self.state.pending_empty_worktrees.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.state.pending_empty_worktrees);
        for entry in pending {
            if now - entry.queued_at >= WAKE_TTL {
                let reason = format!(
                    "stopped waiting to remove empty worker worktree for branch {}: exceeded retry window ({}s); kept intact",
                    entry.branch,
                    WAKE_TTL.num_seconds()
                );
                self.record_kept_empty_worktree_event(
                    &entry,
                    entry.worktree_path.as_deref(),
                    "empty_worker_cleanup_expired",
                    &reason,
                    now,
                );
                continue;
            }
            if !self.boards.is_empty() && !self.boards.contains_key(&entry.board) {
                continue;
            }
            self.cleanup_or_defer_empty_worker_worktree(entry, None, now)
                .await;
        }
    }

    /// Resolves the `local_runs` record corresponding to a daemon-managed [`WorktreeRecord`],
    /// stripping the `<repo-slug>/` prefix (and any timestamp collision suffix) from `record.id`.
    fn local_run_for_worktree(
        &self,
        record: &crate::worktree::WorktreeRecord,
    ) -> Option<LocalRunRecord> {
        if let Some(run_id) = crate::worktree::worktree_run_id(&record.id)
            && let Ok(Some(rec)) = self.db.get_local_run(run_id)
        {
            return Some(rec);
        }
        if let Some(base_id) = crate::worktree::worktree_run_id_base(&record.id)
            && crate::worktree::worktree_run_id(&record.id) != Some(base_id)
            && let Ok(Some(rec)) = self.db.get_local_run(base_id)
        {
            return Some(rec);
        }
        self.db.get_local_run(&record.id).ok().flatten()
    }

    /// Best-effort check whether any available attached interactive host currently has a live
    /// running session pointing at `wt_path`, so dirty/kept worktrees are never removed out
    /// from under an active interactive session.
    async fn interactive_host_uses_worktree(&self, repo_root: &Path, wt_path: &Path) -> bool {
        for host in self.reconcile_interactive_hosts_map().into_values() {
            let available = tokio::time::timeout(self.timing.thread_check, host.is_available())
                .await
                .unwrap_or(false);
            if !available {
                continue;
            }
            let Ok(Ok(running_ids)) =
                tokio::time::timeout(self.timing.thread_check, host.running_sessions(repo_root))
                    .await
            else {
                continue;
            };
            for sid in running_ids {
                if let Ok(Ok(Some(info))) =
                    tokio::time::timeout(self.timing.thread_check, host.session_info(&sid)).await
                    && info
                        .worktree
                        .as_deref()
                        .is_some_and(|p| crate::worktree::same_path_paths(p, wt_path))
                {
                    return true;
                }
            }
        }
        false
    }

    /// Reconciles all tracked and untracked daemon-managed worktrees not owned by any live
    /// worker, judge, pull-claimed managed run, or un-reconciled active `local_runs` entry:
    /// - Reaps clean tracked ended worktrees (stashing build caches first).
    /// - Sweeps `$BOARD_HOME/worktrees/<repo-slug>/*` for untracked linked git worktrees
    ///   (removing clean ones immediately, adopting dirty ones into retention tracking).
    /// - Archives uncommitted diffs (Trail Rule) and reaps dirty/kept ended worktrees when
    ///   their run was preempted on daemon stop, their task is closed past grace, their
    ///   terminal review grace elapsed, or their retention window expired.
    pub(super) async fn cleanup_ended_worktrees(&mut self, now: Timestamp) {
        self.drain_pending_empty_worktrees(now).await;
        let mut active: BTreeSet<String> = self
            .state
            .workers
            .values()
            .filter_map(|w| w.worktree_id.clone())
            .chain(
                self.state
                    .judges
                    .iter()
                    .filter_map(|r| r.worktree_id.clone()),
            )
            .chain(
                self.state
                    .managed_runs
                    .values()
                    .filter_map(|r| r.worktree_id.clone()),
            )
            .chain(
                self.state
                    .pending_empty_worktrees
                    .iter()
                    .filter_map(|p| p.worktree_id.clone()),
            )
            .collect();
        let mut active_paths: BTreeSet<PathBuf> = self
            .state
            .workers
            .values()
            .filter_map(|w| w.worktree_path.clone())
            .chain(
                self.state
                    .judges
                    .iter()
                    .filter_map(|r| r.worktree_path.clone()),
            )
            .chain(
                self.state
                    .managed_runs
                    .values()
                    .filter_map(|r| r.worktree_path.clone()),
            )
            .chain(
                self.state
                    .pending_empty_worktrees
                    .iter()
                    .filter_map(|p| p.worktree_path.clone()),
            )
            .collect();

        // Protect any non-terminal `local_runs` row that has NOT been marked with a queued
        // `pending_terminal_sync` (e.g. a live T3 run or un-reconciled potentially-live ACP
        // process across restart). Runs preempted by `Daemon::stop` are either already terminal
        // (`Orphaned`) or carry `pending_terminal_sync`, so they are eligible for reaping.
        let mut active_local_run_ids: BTreeSet<String> = BTreeSet::new();
        if let Ok(local_active) = self.db.list_active_local_runs() {
            for rec in local_active {
                if parse_pending_terminal_sync(rec.meta_json.as_deref()).is_some() {
                    continue;
                }
                active_local_run_ids.insert(rec.run_id);
                if let Some(wt_path) = rec.worktree_path {
                    active_paths.insert(wt_path);
                }
            }
        }
        let canon_active_paths: BTreeSet<PathBuf> = active_paths
            .iter()
            .map(|p| std::fs::canonicalize(p).unwrap_or_else(|_| p.clone()))
            .collect();
        if let Ok(records) = self.worktrees.records() {
            for record in &records {
                let canon_rec =
                    std::fs::canonicalize(&record.path).unwrap_or_else(|_| record.path.clone());
                let matches_active_local = crate::worktree::worktree_run_id(&record.id)
                    .is_some_and(|rid| active_local_run_ids.contains(rid))
                    || crate::worktree::worktree_run_id_base(&record.id)
                        .is_some_and(|rid| active_local_run_ids.contains(rid));
                if matches_active_local || canon_active_paths.contains(&canon_rec) {
                    active.insert(record.id.clone());
                }
            }
            for record in records {
                if active.contains(&record.id) || !record.is_cleanup_due(now) {
                    continue;
                }
                if let Some(local_run) = self.local_run_for_worktree(&record)
                    && matches!(local_run.kind.as_str(), "worker" | "review" | "after-merge")
                    && let Some(task_id) = local_run.task_id.as_ref()
                {
                    self.stash_build_cache_before_cleanup_with_baseline(
                        &record.id,
                        std::slice::from_ref(task_id),
                        &local_run.kind,
                        &local_run.run_id,
                        local_run.state == LocalRunState::Finished,
                        now,
                    )
                    .await;
                }
            }
        }
        if let Err(err) = self.worktrees.cleanup_ended(&active, now).await {
            tracing::warn!("cleaning up ended worktrees: {err:#}");
        }
        if let Err(err) = self
            .worktrees
            .sweep_untracked(&active, &active_paths, now)
            .await
        {
            tracing::warn!("sweeping untracked worktrees: {err:#}");
        }
        self.reap_dirty_and_kept_worktrees(&active, &canon_active_paths, now)
            .await;
        if let Err(err) = self.worktrees.prune_build_cache(now).await {
            tracing::warn!("pruning build cache: {err:#}");
        }
        self.evict_closed_task_build_caches(now).await;
        let pruned_archives = self.worktrees.prune_worktree_archives(now);
        if pruned_archives > 0 {
            tracing::debug!("pruned {pruned_archives} expired dirty-worktree archive patch(es)");
        }
    }

    /// Reaps tracked [`WorktreeStatus::DirtySkipped`] and [`WorktreeStatus::Kept`] worktrees
    /// not owned by any active run after archiving their uncommitted changes to
    /// `$BOARD_HOME/state/worktree-archives/` (Trail Rule), when any explicit retention policy
    /// condition holds:
    /// 1. The run was preempted during graceful daemon shutdown (`preempted_on_stop`).
    /// 2. The worktree exceeded [`WorktreeManager::dirty_worktree_retention`] (default 24h)
    ///    and no active interactive host session uses it.
    /// 3. The worktree is an ended `review/*` worktree past
    ///    [`WorktreeManager::closed_task_dirty_grace`] (default 1h).
    /// 4. The owning task is closed (`done` or `dropped`) on the board and the worktree is
    ///    past [`WorktreeManager::closed_task_dirty_grace`] (throttled to once per 60s).
    async fn reap_dirty_and_kept_worktrees(
        &mut self,
        active_ids: &BTreeSet<String>,
        canon_active_paths: &BTreeSet<PathBuf>,
        now: Timestamp,
    ) {
        let Ok(records) = self.worktrees.records() else {
            return;
        };
        let dirty_retention = self.worktrees.dirty_worktree_retention();
        let closed_grace = self.worktrees.closed_task_dirty_grace();
        let allow_closed_probe = self.worktrees.should_check_closed_dirty_worktrees(now);
        let mut probed_server = false;
        let mut server_unreachable = false;

        for record in records {
            if !matches!(
                record.status,
                crate::worktree::WorktreeStatus::DirtySkipped
                    | crate::worktree::WorktreeStatus::Kept
            ) {
                continue;
            }
            let canon_rec =
                std::fs::canonicalize(&record.path).unwrap_or_else(|_| record.path.clone());
            if active_ids.contains(&record.id) || canon_active_paths.contains(&canon_rec) {
                continue;
            }

            let local_run = self.local_run_for_worktree(&record);
            let age = now - record.last_used_at;

            // 1. Preempted ACP run interrupted during daemon shutdown: stash per-task build
            //    cache (without overwriting repo baseline), archive uncommitted edits, and reap
            //    immediately on restart.
            if let Some(ref lr) = local_run
                && local_run_was_preempted_on_stop(lr)
            {
                if matches!(lr.kind.as_str(), "worker" | "review" | "after-merge")
                    && let Some(task_id) = lr.task_id.as_ref()
                {
                    self.stash_build_cache_before_cleanup_with_baseline(
                        &record.id,
                        std::slice::from_ref(task_id),
                        &lr.kind,
                        &lr.run_id,
                        false,
                        now,
                    )
                    .await;
                }
                if let Err(err) = self
                    .worktrees
                    .archive_and_remove_dirty(
                        &record.id,
                        "preempted ACP run worktree reaped after archiving dirty state",
                        now,
                    )
                    .await
                {
                    tracing::warn!(
                        "archiving and reaping preempted worktree {}: {err:#}",
                        record.id
                    );
                }
                continue;
            }

            // 2. Retention window expired (default 24h).
            if age >= dirty_retention {
                if self
                    .interactive_host_uses_worktree(&record.repo_root, &record.path)
                    .await
                {
                    continue;
                }
                let reason = format!(
                    "dirty/kept worktree exceeded retention window ({}h)",
                    dirty_retention.num_hours()
                );
                if let Err(err) = self
                    .worktrees
                    .archive_and_remove_dirty(&record.id, &reason, now)
                    .await
                {
                    tracing::warn!(
                        "archiving and reaping expired worktree {}: {err:#}",
                        record.id
                    );
                }
                continue;
            }

            // 3. Ended ephemeral `review/*` worktree past closed-task grace (e.g. `__pycache__`
            //    or subdir `target/` left behind by test verification).
            if record.branch.starts_with("review/")
                && age >= closed_grace
                && local_run.as_ref().is_some_and(|r| r.state.is_terminal())
            {
                if let Err(err) = self
                    .worktrees
                    .archive_and_remove_dirty(
                        &record.id,
                        "terminal review worktree reaped after archiving dirty state",
                        now,
                    )
                    .await
                {
                    tracing::warn!(
                        "archiving and reaping terminal review worktree {}: {err:#}",
                        record.id
                    );
                }
                continue;
            }

            // 4. Closed task (`done` or `dropped`) past closed-task grace (default 1h).
            if !allow_closed_probe || server_unreachable || age < closed_grace {
                continue;
            }
            let task_id = local_run
                .as_ref()
                .and_then(|r| r.task_id.clone())
                .or_else(|| crate::worktree::task_branch_id(&record.branch))
                .or_else(|| crate::worktree::review_branch_task_id(&record.branch));
            let Some(task_id) = task_id else {
                continue;
            };
            probed_server = true;
            let detail = match self.client().task(&task_id).await {
                Ok(detail) => detail,
                Err(err) => {
                    if error_code(&err) == Some(ErrorCode::NotFound)
                        || err.to_string().contains("404")
                        || err.to_string().contains("not found")
                    {
                        continue;
                    }
                    tracing::debug!(
                        "stopping closed-task dirty worktree reaping after server error on {task_id}: {err:#}"
                    );
                    server_unreachable = true;
                    continue;
                }
            };
            if !detail.task.status.is_closed() {
                continue;
            }
            if self
                .interactive_host_uses_worktree(&record.repo_root, &record.path)
                .await
            {
                continue;
            }
            let reason = format!("task {task_id} is closed ({:?})", detail.task.status);
            if let Err(err) = self
                .worktrees
                .archive_and_remove_dirty(&record.id, &reason, now)
                .await
            {
                tracing::warn!(
                    "archiving and reaping closed-task worktree {} ({task_id}): {err:#}",
                    record.id
                );
            }
        }
        if probed_server {
            self.worktrees.mark_closed_dirty_worktrees_checked(now);
        }
    }

    /// Evicts stashed per-task build-cache slots whose task is already closed (`done` or
    /// `dropped`) on the board, even when that task was merged or closed on another host.
    /// When a non-expired `done` task's stashed cache is newer than `_baseline`, promotes it
    /// to `_baseline` before removing the per-task slot. Throttled to at most once per 60s
    /// and short-circuits on server reachability failures so outages never stall cleanup.
    pub(super) async fn evict_closed_task_build_caches(&mut self, now: Timestamp) {
        const EVICT_INTERVAL: TimeDelta = TimeDelta::seconds(60);
        if self
            .last_build_cache_closed_evict
            .is_some_and(|last| now - last < EVICT_INTERVAL)
        {
            return;
        }
        let slots = match self.worktrees.list_stashed_task_slots().await {
            Ok(slots) => slots,
            Err(err) => {
                tracing::warn!("listing stashed build-cache slots: {err:#}");
                return;
            }
        };
        if slots.is_empty() {
            return;
        }
        self.last_build_cache_closed_evict = Some(now);
        let ttl = self.worktrees.build_cache_policy().ttl;
        for (repo_slug, task_id) in slots {
            let detail = match self.client().task(&task_id).await {
                Ok(detail) => detail,
                Err(err) => {
                    if err.to_string().contains("404") || err.to_string().contains("not found") {
                        continue;
                    }
                    tracing::debug!(
                        "stopping closed-task build-cache eviction after server error on {task_id}: {err:#}"
                    );
                    break;
                }
            };
            if !detail.task.status.is_closed() {
                continue;
            }
            if detail.task.status == board_proto::TaskStatus::Done
                && ttl > TimeDelta::zero()
                && let Some(stashed) = self
                    .worktrees
                    .task_build_cache_candidate(&repo_slug, &task_id)
                && now - stashed.updated_at < ttl
            {
                let baseline_stale = self
                    .worktrees
                    .baseline_build_cache_candidate(&repo_slug)
                    .is_none_or(|base| base.updated_at < stashed.updated_at);
                if baseline_stale {
                    let _ = self
                        .worktrees
                        .refresh_baseline_build_cache(
                            &repo_slug,
                            &stashed.target_dir,
                            "closed_task",
                            task_id.as_str(),
                            Some(&task_id),
                            now,
                        )
                        .await;
                }
            }
            match self
                .worktrees
                .remove_task_build_cache(&repo_slug, &task_id)
                .await
            {
                Ok(true) => {
                    let _ = state::append_worktree_event(
                        &self.ctx.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "build_cache_task_evicted",
                            "repo_slug": repo_slug,
                            "task_id": task_id,
                            "task_status": detail.task.status,
                            "reason": "task_closed",
                        }),
                    );
                }
                Ok(false) => {}
                Err(err) => {
                    tracing::warn!(
                        "evicting closed task build cache for {task_id} ({repo_slug}): {err:#}"
                    );
                }
            }
        }
    }

    /// Collects candidate `target/` build-cache directories for a review of `tasks`, ordered
    /// newest-first across `local_runs`, live in-memory runs, and the per-task stashed CoW
    /// build cache. Never returns `project`'s shared `target/` or `exclude_worktree`'s own
    /// `target/`.
    pub(super) async fn collect_review_build_cache_candidates(
        &self,
        project: &Path,
        repo_key: Option<&str>,
        tasks: &[TaskId],
        exclude_run_id: &str,
        exclude_worktree: Option<&Path>,
    ) -> Vec<crate::worktree::BuildCacheCandidate> {
        let slug = crate::worktree::repo_slug(repo_key, project);
        let canon_project = std::fs::canonicalize(project).ok();
        let canon_exclude = exclude_worktree.and_then(|p| std::fs::canonicalize(p).ok());
        let is_excluded_wt = |wt: &Path| {
            let canon_wt = std::fs::canonicalize(wt).ok();
            let same_project = match (canon_wt.as_deref(), canon_project.as_deref()) {
                (Some(a), Some(b)) => a == b,
                _ => wt == project,
            };
            let same_exclude = exclude_worktree.is_some_and(|ex| {
                match (canon_wt.as_deref(), canon_exclude.as_deref()) {
                    (Some(a), Some(b)) => a == b,
                    _ => wt == ex,
                }
            });
            same_project || same_exclude
        };

        let mut candidates: Vec<crate::worktree::BuildCacheCandidate> = Vec::new();
        for task_id in tasks {
            if let Ok(rows) = self.db.list_local_runs_for_task(task_id) {
                for rec in rows {
                    if !matches!(rec.kind.as_str(), "worker" | "review" | "after-merge") {
                        continue;
                    }
                    if !exclude_run_id.is_empty() && rec.run_id == exclude_run_id {
                        continue;
                    }
                    let mut wt = rec
                        .worktree_path
                        .filter(|p| !p.as_os_str().is_empty() && !is_excluded_wt(p));
                    if wt.is_none()
                        && let Some(host) = self.attached_interactive_host_by_kind(&rec.runner)
                        && let Some(tid) = rec.session_id.as_deref()
                        && let Ok(Ok(Some(info))) =
                            tokio::time::timeout(self.timing.thread_check, host.session_info(tid))
                                .await
                    {
                        wt = info
                            .worktree
                            .filter(|p| !p.as_os_str().is_empty() && !is_excluded_wt(p));
                    }
                    if let Some(wt_path) = wt {
                        candidates.push(crate::worktree::BuildCacheCandidate {
                            target_dir: wt_path.join("target"),
                            source_label: format!("{} worktree ({})", rec.kind, rec.run_id),
                            updated_at: rec.updated_at,
                        });
                    }
                }
            }

            if let Some(worker) = self.state.workers.get(task_id)
                && worker.run_id.as_deref() != Some(exclude_run_id)
                && let Some(wt_path) = worker.worktree_path.as_deref()
                && !is_excluded_wt(wt_path)
            {
                candidates.push(crate::worktree::BuildCacheCandidate {
                    target_dir: wt_path.join("target"),
                    source_label: format!(
                        "worker worktree ({})",
                        worker.run_id.as_deref().unwrap_or("live")
                    ),
                    updated_at: worker.started_at,
                });
            }

            for judge in &self.state.judges {
                if judge.kind != JudgeKind::Review || !judge.tasks.contains(task_id) {
                    continue;
                }
                if !exclude_run_id.is_empty() && judge.run_id.as_deref() == Some(exclude_run_id) {
                    continue;
                }
                if let Some(wt_path) = judge.worktree_path.as_deref()
                    && !is_excluded_wt(wt_path)
                {
                    candidates.push(crate::worktree::BuildCacheCandidate {
                        target_dir: wt_path.join("target"),
                        source_label: format!(
                            "review worktree ({})",
                            judge.run_id.as_deref().unwrap_or("live")
                        ),
                        updated_at: judge.started_at,
                    });
                }
            }

            for run in self.state.managed_runs.values() {
                if !matches!(run.kind, RunKind::Worker | RunKind::Review) {
                    continue;
                }
                if !exclude_run_id.is_empty() && run.run_id.as_str() == exclude_run_id {
                    continue;
                }
                let matches_task =
                    run.task_id.as_ref() == Some(task_id) || run.tasks.contains(task_id);
                if !matches_task {
                    continue;
                }
                if let Some(wt_path) = run.worktree_path.as_deref()
                    && !is_excluded_wt(wt_path)
                {
                    candidates.push(crate::worktree::BuildCacheCandidate {
                        target_dir: wt_path.join("target"),
                        source_label: format!(
                            "{} worktree ({})",
                            run_kind_str(run.kind),
                            run.run_id
                        ),
                        updated_at: run.last_renewed_at.unwrap_or(run.started_at),
                    });
                }
            }

            if let Some(stashed) = self.worktrees.task_build_cache_candidate(&slug, task_id) {
                candidates.push(stashed);
            }
        }

        candidates.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.target_dir.cmp(&b.target_dir))
        });

        let mut seen = BTreeSet::new();
        candidates.retain(|c| {
            let key = std::fs::canonicalize(&c.target_dir).unwrap_or_else(|_| c.target_dir.clone());
            seen.insert(key)
        });
        candidates
    }

    /// Seeds a freshly created daemon-managed review worktree's `target/` directory via CoW
    /// clone before spawning the review runner. Best-effort: never blocks or fails the review
    /// launch when no cache exists or CoW cloning is unsupported.
    pub(super) async fn seed_review_worktree_build_cache(
        &self,
        project: &Path,
        repo_key: Option<&str>,
        tasks: &[TaskId],
        run_id: &str,
        dst_worktree: &Path,
        now: Timestamp,
    ) {
        if tasks.is_empty() {
            return;
        }
        let candidates = self
            .collect_review_build_cache_candidates(
                project,
                repo_key,
                tasks,
                run_id,
                Some(dst_worktree),
            )
            .await;
        if candidates.is_empty() {
            return;
        }
        match self
            .worktrees
            .seed_review_target(dst_worktree, project, &candidates, now)
            .await
        {
            Ok(crate::worktree::BuildCacheSeedOutcome::Seeded {
                source_target,
                source_label,
            }) => {
                tracing::info!(
                    "review run {run_id}: seeded {}/target via CoW clone from {source_label} ({})",
                    dst_worktree.display(),
                    source_target.display()
                );
            }
            Ok(crate::worktree::BuildCacheSeedOutcome::NotSeeded { reason }) => {
                tracing::debug!(
                    "review run {run_id}: build cache not seeded into {} ({reason})",
                    dst_worktree.display()
                );
            }
            Err(err) => {
                tracing::warn!(
                    "review run {run_id}: build cache seeding failed for {}: {err:#}; proceeding with empty target/",
                    dst_worktree.display()
                );
            }
        }
    }

    /// Returns a brief hint for legacy T3-managed review worktrees pointing at the newest
    /// existing non-empty `target/` directory for `tasks`, so the T3 judge can CoW-clone it
    /// before its first build without racing the daemon.
    pub(super) async fn t3_review_build_cache_note(
        &self,
        project: &Path,
        repo_key: Option<&str>,
        tasks: &[TaskId],
        exclude_run_id: &str,
    ) -> Option<String> {
        if tasks.is_empty() {
            return None;
        }
        let candidates = self
            .collect_review_build_cache_candidates(project, repo_key, tasks, exclude_run_id, None)
            .await;
        for cand in candidates {
            let Ok(meta) = tokio::fs::symlink_metadata(&cand.target_dir).await else {
                continue;
            };
            if !meta.file_type().is_dir() {
                continue;
            }
            let Ok(mut rd) = tokio::fs::read_dir(&cand.target_dir).await else {
                continue;
            };
            if matches!(rd.next_entry().await, Ok(Some(_))) {
                return Some(crate::brief::review_build_cache_note(&cand.target_dir));
            }
        }
        None
    }

    /// Ensures `$BOARD_HOME/worktrees/.build-cache/<repo>/_baseline/target` is populated when
    /// currently absent or expired, bootstrapping via CoW clone from:
    /// 1. The newest non-expired stashed per-task build cache for this repo;
    /// 2. The newest clean ended worker/review worktree still on disk for this repo;
    /// 3. The shared `project/target` (skipped cleanly if locked by an active Cargo build).
    pub(super) async fn ensure_repo_baseline_build_cache(
        &self,
        project: &Path,
        repo_key: Option<&str>,
        exclude_worktree: Option<&Path>,
        now: Timestamp,
    ) -> Option<crate::worktree::BuildCacheCandidate> {
        let slug = crate::worktree::repo_slug(repo_key, project);
        let ttl = self.worktrees.build_cache_policy().ttl;
        if ttl <= TimeDelta::zero() {
            return None;
        }
        if let Some(existing) = self.worktrees.baseline_build_cache_candidate(&slug)
            && now - existing.updated_at < ttl
        {
            return Some(existing);
        }

        // 1. Bootstrap from the newest warm per-task stashed cache for this repo.
        if let Some(stashed) = self
            .worktrees
            .newest_stashed_build_cache_candidate(&slug, now)
            && matches!(
                self.worktrees
                    .refresh_baseline_build_cache(
                        &slug,
                        &stashed.target_dir,
                        "stashed_cache",
                        &stashed.source_label,
                        None,
                        now,
                    )
                    .await,
                Ok(crate::worktree::BuildCacheStashOutcome::Stashed { .. })
            )
            && let Some(fresh) = self.worktrees.baseline_build_cache_candidate(&slug)
        {
            return Some(fresh);
        }

        // 2. Bootstrap from the newest clean ended worker/review worktree still on disk.
        let active: BTreeSet<String> = self
            .state
            .workers
            .values()
            .filter_map(|w| w.worktree_id.clone())
            .chain(
                self.state
                    .judges
                    .iter()
                    .filter_map(|j| j.worktree_id.clone()),
            )
            .chain(
                self.state
                    .managed_runs
                    .values()
                    .filter_map(|r| r.worktree_id.clone()),
            )
            .collect();
        if let Ok(mut records) = self.worktrees.records() {
            records.retain(|r| {
                r.repo_slug == slug
                    && !active.contains(&r.id)
                    && !crate::worktree::same_path_paths(&r.path, project)
                    && exclude_worktree
                        .is_none_or(|ex| !crate::worktree::same_path_paths(&r.path, ex))
            });
            records.sort_by(|a, b| {
                b.last_used_at
                    .cmp(&a.last_used_at)
                    .then_with(|| b.id.cmp(&a.id))
            });
            for rec in records {
                let target_dir = rec.path.join("target");
                if !target_dir.is_dir() {
                    continue;
                }
                if !self.worktrees.worktree_is_git_clean(&rec.path).await {
                    continue;
                }
                if matches!(
                    self.worktrees
                        .refresh_baseline_build_cache(
                            &slug,
                            &target_dir,
                            "worktree",
                            &rec.id,
                            None,
                            now,
                        )
                        .await,
                    Ok(crate::worktree::BuildCacheStashOutcome::Stashed { .. })
                ) && let Some(fresh) = self.worktrees.baseline_build_cache_candidate(&slug)
                {
                    return Some(fresh);
                }
            }
        }

        // 3. Fallback: bootstrap from shared `project/target` when idle (not Cargo-locked).
        let repo_target = project.join("target");
        if repo_target.is_dir()
            && matches!(
                self.worktrees
                    .refresh_baseline_build_cache(
                        &slug,
                        &repo_target,
                        "repo_root",
                        "repo-root",
                        None,
                        now,
                    )
                    .await,
                Ok(crate::worktree::BuildCacheStashOutcome::Stashed { .. })
            )
        {
            return self.worktrees.baseline_build_cache_candidate(&slug);
        }

        None
    }

    /// Seeds a fresh worker worktree's `target/` directory via CoW clone from the task's own
    /// stashed cache (when newer, e.g. retries) or the rolling per-repo `_baseline` cache.
    /// Best-effort: never blocks or fails the worker launch when no cache exists or CoW cloning
    /// is unsupported.
    pub(super) async fn seed_worker_worktree_build_cache(
        &self,
        project: &Path,
        repo_key: Option<&str>,
        task_id: Option<&TaskId>,
        run_id: &str,
        dst_worktree: &Path,
        now: Timestamp,
    ) -> Option<crate::worktree::BuildCacheSeedOutcome> {
        let slug = crate::worktree::repo_slug(repo_key, project);
        let ttl = self.worktrees.build_cache_policy().ttl;
        if ttl <= TimeDelta::zero() {
            return None;
        }
        let baseline = self
            .ensure_repo_baseline_build_cache(project, repo_key, Some(dst_worktree), now)
            .await;

        let mut candidates: Vec<(bool, crate::worktree::BuildCacheCandidate)> = Vec::new();
        if let Some(tid) = task_id
            && let Some(task_cand) = self.worktrees.task_build_cache_candidate(&slug, tid)
            && now - task_cand.updated_at < ttl
        {
            candidates.push((true, task_cand));
        }
        if let Some(base_cand) = baseline {
            candidates.push((false, base_cand));
        }
        if candidates.is_empty()
            && let Some(stashed) = self
                .worktrees
                .newest_stashed_build_cache_candidate(&slug, now)
        {
            candidates.push((false, stashed));
        }
        if candidates.is_empty() {
            return None;
        }
        // Prefer newest candidate; break timestamp ties in favor of the task's own cache.
        candidates.sort_by(|a, b| {
            b.1.updated_at
                .cmp(&a.1.updated_at)
                .then_with(|| b.0.cmp(&a.0))
                .then_with(|| a.1.target_dir.cmp(&b.1.target_dir))
        });
        let mut seen = BTreeSet::new();
        let ordered: Vec<crate::worktree::BuildCacheCandidate> = candidates
            .into_iter()
            .map(|(_, c)| c)
            .filter(|c| {
                let key =
                    std::fs::canonicalize(&c.target_dir).unwrap_or_else(|_| c.target_dir.clone());
                seen.insert(key)
            })
            .collect();

        match self
            .worktrees
            .seed_worker_target(dst_worktree, &ordered, now)
            .await
        {
            Ok(outcome) => {
                match &outcome {
                    crate::worktree::BuildCacheSeedOutcome::Seeded {
                        source_target,
                        source_label,
                    } => {
                        tracing::info!(
                            "worker run {run_id}: seeded {}/target via CoW clone from {source_label} ({})",
                            dst_worktree.display(),
                            source_target.display()
                        );
                    }
                    crate::worktree::BuildCacheSeedOutcome::NotSeeded { reason } => {
                        tracing::debug!(
                            "worker run {run_id}: build cache not seeded into {} ({reason})",
                            dst_worktree.display()
                        );
                    }
                }
                Some(outcome)
            }
            Err(err) => {
                tracing::warn!(
                    "worker run {run_id}: build cache seeding failed for {}: {err:#}; proceeding with empty target/",
                    dst_worktree.display()
                );
                None
            }
        }
    }

    /// Best-effort post-create seeding for a freshly spawned T3 worker worktree: locates the
    /// T3-created worktree path, CoW-seeds `target/` when absent, and pre-installs git-ignored
    /// Bun dependencies when absent. Returns the resolved worktree path (never `project`).
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn seed_t3_worker_worktree(
        &self,
        project: &Path,
        repo_key: Option<&str>,
        task_id: Option<&TaskId>,
        run_id: &str,
        handle: &RunHandle,
        branch: Option<&str>,
        now: Timestamp,
    ) -> Option<PathBuf> {
        let mut resolved: Option<PathBuf> = None;
        if let Some(host) = self.attached_interactive_host_by_kind(&handle.runner)
            && let Ok(Ok(Some(info))) = tokio::time::timeout(
                self.timing.thread_check,
                host.session_info(&handle.native_id),
            )
            .await
        {
            resolved = info.worktree.filter(|p| {
                !p.as_os_str().is_empty()
                    && !crate::worktree::same_path_paths(p, project)
                    && p.is_dir()
            });
        }
        if resolved.is_none()
            && let Some(br) = branch
            && let Ok(Some(wt)) = crate::worktree::find_worktree_for_branch(project, br).await
            && !crate::worktree::same_path_paths(&wt, project)
            && wt.is_dir()
        {
            resolved = Some(wt);
        }
        if resolved.is_none()
            && let Some(wd) = handle.workdir.as_deref()
            && !crate::worktree::same_path_paths(wd, project)
            && wd.is_dir()
        {
            resolved = Some(wd.to_path_buf());
        }

        let Some(wt_path) = resolved else {
            let _ = state::append_worktree_event(
                &self.ctx.home,
                &serde_json::json!({
                    "at": now,
                    "action": "t3_worker_worktree_seed_skipped",
                    "run_id": run_id,
                    "task_id": task_id,
                    "thread": handle.native_id,
                    "branch": branch,
                    "reason": "could not locate T3 worker worktree path",
                }),
            );
            return None;
        };

        self.seed_worker_worktree_build_cache(project, repo_key, task_id, run_id, &wt_path, now)
            .await;
        self.worktrees.seed_bun_deps(&wt_path, now).await;
        Some(wt_path)
    }

    /// Preserves a worker or review worktree's `target/` directory in the per-task CoW build
    /// cache right before [`Self::cleanup_worktree`] removes the worktree, and promotes clean
    /// completed worker/review caches to the rolling per-repo `_baseline` slot.
    pub(super) async fn stash_build_cache_before_cleanup(
        &self,
        worktree_id: &str,
        tasks: &[TaskId],
        source_kind: &str,
        source_run_id: &str,
        now: Timestamp,
    ) {
        self.stash_build_cache_before_cleanup_with_baseline(
            worktree_id,
            tasks,
            source_kind,
            source_run_id,
            true,
            now,
        )
        .await;
    }

    pub(super) async fn stash_build_cache_before_cleanup_with_baseline(
        &self,
        worktree_id: &str,
        tasks: &[TaskId],
        source_kind: &str,
        source_run_id: &str,
        promote_baseline: bool,
        now: Timestamp,
    ) {
        if tasks.is_empty() {
            return;
        }
        let record = match self.worktrees.store().get(worktree_id) {
            Ok(Some(rec)) => rec,
            _ => return,
        };
        let src_target = record.path.join("target");
        if !src_target.exists() {
            return;
        }
        let mut allow_baseline = promote_baseline;
        for task_id in tasks {
            if let Ok(detail) = self.client().task(task_id).await
                && detail.task.status.is_closed()
            {
                if detail.task.status == board_proto::TaskStatus::Dropped {
                    allow_baseline = false;
                }
                let _ = self
                    .worktrees
                    .remove_task_build_cache(&record.repo_slug, task_id)
                    .await;
                continue;
            }
            match self
                .worktrees
                .stash_build_cache(
                    &record.repo_slug,
                    task_id,
                    &record.path,
                    source_kind,
                    source_run_id,
                    now,
                )
                .await
            {
                Ok(crate::worktree::BuildCacheStashOutcome::Stashed { cache_target }) => {
                    tracing::debug!(
                        "stashed build cache for {task_id} from {source_kind} {source_run_id} at {}",
                        cache_target.display()
                    );
                }
                Ok(
                    crate::worktree::BuildCacheStashOutcome::NoTarget
                    | crate::worktree::BuildCacheStashOutcome::Skipped { .. }
                    | crate::worktree::BuildCacheStashOutcome::Unsupported { .. },
                ) => {}
                Ok(crate::worktree::BuildCacheStashOutcome::Failed { error }) => {
                    tracing::warn!(
                        "stashing build cache for {task_id} from {worktree_id} failed: {error}"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        "stashing build cache for {task_id} from {worktree_id} failed: {err:#}"
                    );
                }
            }
        }

        if allow_baseline && matches!(source_kind, "worker" | "review" | "after-merge") {
            if self.worktrees.worktree_is_git_clean(&record.path).await {
                match self
                    .worktrees
                    .refresh_baseline_build_cache(
                        &record.repo_slug,
                        &src_target,
                        source_kind,
                        source_run_id,
                        tasks.first(),
                        now,
                    )
                    .await
                {
                    Ok(crate::worktree::BuildCacheStashOutcome::Stashed { cache_target }) => {
                        tracing::debug!(
                            "refreshed baseline build cache for {} from {source_kind} {source_run_id} at {}",
                            record.repo_slug,
                            cache_target.display()
                        );
                    }
                    Ok(
                        crate::worktree::BuildCacheStashOutcome::NoTarget
                        | crate::worktree::BuildCacheStashOutcome::Skipped { .. }
                        | crate::worktree::BuildCacheStashOutcome::Unsupported { .. },
                    ) => {}
                    Ok(crate::worktree::BuildCacheStashOutcome::Failed { error }) => {
                        tracing::warn!(
                            "refreshing baseline build cache for {} from {worktree_id} failed: {error}",
                            record.repo_slug
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            "refreshing baseline build cache for {} from {worktree_id} failed: {err:#}",
                            record.repo_slug
                        );
                    }
                }
            } else {
                let _ = state::append_worktree_event(
                    &self.ctx.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_baseline_skipped",
                        "repo_slug": record.repo_slug,
                        "task_id": tasks.first(),
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "reason": "worktree is dirty",
                    }),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::interactive_host::{InteractiveHost, RecentMessages, SessionInfo};

    struct StubSessionHost {
        kind: &'static str,
        source: AgentSource,
        sessions: BTreeMap<String, SessionInfo>,
    }

    impl InteractiveHost for StubSessionHost {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn agent_source(&self) -> AgentSource {
            self.source
        }
        fn native_id_key(&self) -> &'static str {
            if self.kind == "t3" {
                "t3_thread"
            } else {
                "orca_session_id"
            }
        }
        fn session_info<'a>(
            &'a self,
            session_id: &'a str,
        ) -> futures_util::future::BoxFuture<'a, anyhow::Result<Option<SessionInfo>>> {
            let found = self.sessions.get(session_id).cloned();
            Box::pin(async move { Ok(found) })
        }
        fn send<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: crate::t3::SendMode,
        ) -> futures_util::future::BoxFuture<'a, anyhow::Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(
            &'a self,
            _: &'a str,
        ) -> futures_util::future::BoxFuture<'a, anyhow::Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn recent_messages<'a>(
            &'a self,
            _: &'a str,
        ) -> futures_util::future::BoxFuture<'a, anyhow::Result<Option<RecentMessages>>> {
            Box::pin(async { Ok(None) })
        }
    }

    #[tokio::test]
    async fn session_info_lookups_resolve_secondary_interactive_host_by_kind() {
        let dir = tempfile::tempdir().unwrap();
        let home = crate::config::Home::at(dir.path().join("home"));
        let project = dir.path().join("project");
        let secondary_wt = dir.path().join("secondary-t3-wt");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&secondary_wt).unwrap();

        let now: Timestamp = "2026-12-26T12:00:00Z".parse().unwrap();
        let task_id: TaskId = "agent-board-1089".parse().unwrap();
        let board_slug: BoardSlug = "agent-board".parse().unwrap();
        let session_id = "thread:sec-t3:w1";

        let orca_primary: Arc<dyn InteractiveHost> = Arc::new(StubSessionHost {
            kind: "orca",
            source: AgentSource::Orca,
            sessions: BTreeMap::new(),
        });
        let mut t3_sessions = BTreeMap::new();
        t3_sessions.insert(
            session_id.to_owned(),
            SessionInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Claude,
                worktree: Some(secondary_wt.clone()),
                runs: Some(1),
                busy: false,
            },
        );
        let t3_secondary: Arc<dyn InteractiveHost> = Arc::new(StubSessionHost {
            kind: "t3",
            source: AgentSource::T3,
            sessions: t3_sessions,
        });

        let client =
            crate::client::Client::new("http://127.0.0.1:9", "tok".into(), None, None).unwrap();
        let ctx = crate::ops::Ctx {
            home,
            config: crate::config::Config::default(),
            client,
            device: "mac-test".parse().unwrap(),
            repo: crate::identity::RepoInfo::default(),
            known: None,
        };
        let daemon = Daemon::new_headless(ctx)
            .with_interactive_host(Some(orca_primary))
            .with_extra_interactive_hosts(vec![t3_secondary]);

        assert_eq!(
            daemon
                .attached_interactive_host_by_kind("orca")
                .map(|h| h.kind()),
            Some("orca")
        );
        assert_eq!(
            daemon
                .attached_interactive_host_by_kind("t3")
                .map(|h| h.kind()),
            Some("t3")
        );
        assert!(daemon.attached_interactive_host_by_kind("none").is_none());

        // 1. `collect_review_build_cache_candidates` resolves missing `worktree_path` via
        //    secondary T3 host `session_info`.
        daemon
            .db
            .upsert_local_run(&crate::local_db::LocalRunRecord {
                run_id: "run-sec-t3-1".to_owned(),
                task_id: Some(task_id.clone()),
                board: board_slug,
                kind: "worker".to_owned(),
                runner: "t3".to_owned(),
                session_id: Some(session_id.to_owned()),
                worktree_path: None,
                branch: Some("task/agent-board-1089".to_owned()),
                cost_units: 1,
                pid: None,
                process_identity: None,
                state: crate::local_db::LocalRunState::Finished,
                lease_expires_at: None,
                created_at: now,
                updated_at: now,
                meta_json: None,
            })
            .unwrap();
        let candidates = daemon
            .collect_review_build_cache_candidates(
                &project,
                Some("github.com/syz51/agent-board"),
                std::slice::from_ref(&task_id),
                "run-review-other",
                None,
            )
            .await;
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].target_dir, secondary_wt.join("target"));

        // 2. `seed_t3_worker_worktree` resolves worktree path via secondary T3 host
        //    `session_info` even when `branch` and `handle.workdir` are absent.
        let handle = crate::runner::RunHandle {
            runner: "t3".to_owned(),
            native_id: session_id.to_owned(),
            link: None,
            agent_id: None,
            workdir: None,
        };
        let resolved = daemon
            .seed_t3_worker_worktree(
                &project,
                Some("github.com/syz51/agent-board"),
                Some(&task_id),
                "run-sec-t3-2",
                &handle,
                None,
                now,
            )
            .await;
        assert_eq!(resolved, Some(secondary_wt));
    }
}
