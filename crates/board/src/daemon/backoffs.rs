//! Holds, dispatcher warnings, project checks, and per-repo/runner/task backoffs.

use super::*;

/// The local T3 project folder for one of the board's repos, with that repo; else the folder
/// `[board_projects]` names for the board, without a repo.
pub(super) fn project_for(config: &Config, board: &Board) -> Option<(Option<String>, PathBuf)> {
    board
        .repos
        .iter()
        .find_map(|repo| lookup_project_repo(config, repo))
        .or_else(|| {
            config
                .board_projects
                .get(&board.slug)
                .map(|path| (None, path.clone()))
        })
}

pub(super) fn check_host_project_config(
    config: &Config,
    home: &Home,
    board: &Board,
) -> std::result::Result<(Option<String>, PathBuf), MissingLocalProject> {
    let config_path = home.config_path();
    let Some((repo, project)) = project_for(config, board) else {
        return Err(MissingLocalProject::Unconfigured {
            detail: no_project_at(board, &config_path),
        });
    };
    if folder_gone(&project) {
        return Err(MissingLocalProject::FolderGone {
            detail: folder_gone_at(board, &project, &config_path),
            path: project,
        });
    }
    Ok((repo, project))
}

/// Warning text when this device cannot host `board` at all (neither any of its repos under
/// `[projects]` nor the board under `[board_projects]` resolves to an existing folder).
pub fn board_missing_project(config: &Config, home: &Home, board: &Board) -> Option<String> {
    check_host_project_config(config, home, board)
        .err()
        .map(|missing| missing.detail().to_owned())
}

/// Warning text for `board board update <slug> --autopilot true` when this device's `config.toml`
/// lacks a `[projects]` path for one or more of the board's repositories (and has no valid
/// `[board_projects]` fallback) or points to a folder missing on disk (`agent-board-594`).
pub fn missing_project_warning(config: &Config, home: &Home, board: &Board) -> Option<String> {
    let config_path = home.config_path();
    if board.repos.is_empty() {
        return match config.board_projects.get(&board.slug) {
            None => Some(no_project_at(board, &config_path)),
            Some(path) if folder_gone(path) => Some(folder_gone_at(board, path, &config_path)),
            Some(_) => None,
        };
    }
    let mut missing_repos = Vec::new();
    for repo in &board.repos {
        match lookup_project_repo(config, repo) {
            Some((_, path)) => {
                if folder_gone(&path) {
                    return Some(folder_gone_at(board, &path, &config_path));
                }
            }
            None => missing_repos.push(repo.clone()),
        }
    }
    if missing_repos.is_empty() {
        return None;
    }
    if let Some(path) = config.board_projects.get(&board.slug) {
        if folder_gone(path) {
            return Some(folder_gone_at(board, path, &config_path));
        }
        return None;
    }
    Some(no_project_for_repos(board, &missing_repos, &config_path))
}

pub(super) fn no_project_at(board: &Board, config_path: &Path) -> String {
    no_project_for_repos(board, &board.repos, config_path)
}

pub(super) fn no_project_for_repos(board: &Board, repos: &[String], config_path: &Path) -> String {
    if repos.is_empty() {
        return format!(
            "no T3 project for board {} on this device: add it under [board_projects] in \
             {}; board watch reads it within a minute",
            board.slug,
            config_path.display()
        );
    }
    format!(
        "no T3 project for {} on this device: add it under [projects] (or the board under \
         [board_projects]) in {}; board watch reads it within a minute",
        repos.join(", "),
        config_path.display()
    )
}

pub(super) fn folder_gone_at(board: &Board, project: &Path, config_path: &Path) -> String {
    format!(
        "the project folder {} of board {} is missing on this device: restore it, point \
         {} at where it is now, or switch the board's autopilot off (board board \
         update {} --autopilot false)",
        project.display(),
        board.slug,
        config_path.display(),
        board.slug
    )
}

pub(super) fn target_repo_for_task<'a>(
    board: &'a Board,
    task: Option<&'a Task>,
    lease_repos: &[String],
) -> Option<std::borrow::Cow<'a, str>> {
    let task = task?;
    if let Some(repo) = task.repo.as_deref() {
        if let Some(canon) = board_proto::canonicalize_task_repo(repo, &board.repos) {
            return Some(if canon == repo {
                std::borrow::Cow::Borrowed(repo)
            } else {
                std::borrow::Cow::Owned(canon)
            });
        }
        return Some(std::borrow::Cow::Borrowed(repo));
    }
    board_proto::infer_task_repo(
        &board.repos,
        &task.title,
        &task.body,
        &task.acceptance,
        lease_repos,
    )
    .map(std::borrow::Cow::Borrowed)
}

pub(super) fn no_project_for_run_at(
    board: &Board,
    explicit_repo: Option<&str>,
    task: Option<&Task>,
    lease_repos: &[String],
    config_path: &Path,
) -> String {
    let target = explicit_repo
        .map(std::borrow::Cow::Borrowed)
        .or_else(|| target_repo_for_task(board, task, lease_repos));
    if let Some(repo) = target {
        return format!(
            "no T3 project for {repo} (board {}) on this device: add it under [projects] \
             (or the board under [board_projects]) in {}; board watch reads it within a minute",
            board.slug,
            config_path.display()
        );
    }
    no_project_at(board, config_path)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MergeBackoffEntry {
    pub(super) until: Timestamp,
    pub(super) observed_at: Timestamp,
}

/// Per-task fallback merge backoff tracker for talking to older servers that do not enforce
/// server-side per-task merge cooldowns.
///
/// Only engaged when a server re-offers the exact same deferred/unclear/failed merge task
/// within a single reconcile tick. Clears an entry ONLY on events naming that exact task
/// (`TaskDone`, or `NoteAdded`/`TaskUpdated` strictly newer than `observed_at`), never on
/// unrelated board events (`agent-board-699`).
#[derive(Debug, Default)]
pub(super) struct MergeBackoff {
    pub(super) waits: BTreeMap<TaskId, MergeBackoffEntry>,
}

impl MergeBackoff {
    pub(super) fn record(&mut self, task: TaskId, until: Timestamp, observed_at: Timestamp) {
        self.waits
            .insert(task, MergeBackoffEntry { until, observed_at });
    }

    pub(super) fn has_active_wait(&mut self, now: Timestamp) -> bool {
        self.waits.retain(|_, entry| now < entry.until);
        !self.waits.is_empty()
    }

    /// Returns `true` when a backed-off task's entry was cleared by `event` on that exact
    /// task, so the caller should reconcile promptly.
    pub(super) fn on_event(&mut self, event: &Event) -> bool {
        let Some(task) = event.task.as_ref() else {
            return false;
        };
        let Some(entry) = self.waits.get(task) else {
            return false;
        };
        let clear = match event.event_type {
            EventType::TaskDone => true,
            EventType::NoteAdded | EventType::TaskUpdated => event.at > entry.observed_at,
            _ => false,
        };
        if clear {
            self.waits.remove(task);
        }
        clear
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReviewWaitEntry {
    pub(super) until: Timestamp,
    pub(super) observed_at: Timestamp,
}

/// Per-task review-wait backoff tracker. Holds `RunKind::Review` pull claims while a
/// parked task is still inside its `REVIEW_PR_WAIT` window and clears a task's wait ONLY
/// when that exact task receives `TaskDone` or a `NoteAdded`/`TaskUpdated` strictly newer
/// than the server timestamp already inspected (`observed_at`), or once `until` passes.
#[derive(Debug, Default)]
pub(super) struct ReviewWaitBackoff {
    pub(super) waits: BTreeMap<TaskId, ReviewWaitEntry>,
}

impl ReviewWaitBackoff {
    pub(super) fn record(&mut self, task: TaskId, until: Timestamp, observed_at: Timestamp) {
        self.waits
            .insert(task, ReviewWaitEntry { until, observed_at });
    }

    pub(super) fn has_active_wait(&mut self, now: Timestamp) -> bool {
        self.waits.retain(|_, entry| now < entry.until);
        !self.waits.is_empty()
    }

    /// Returns `true` when a waiting task's entry was cleared by `event` (so the caller
    /// should reconcile promptly, e.g. right after a PR note lands on the waiting task or
    /// the task leaves `review`).
    pub(super) fn on_event(&mut self, event: &Event) -> bool {
        let Some(task) = event.task.as_ref() else {
            return false;
        };
        let Some(entry) = self.waits.get(task) else {
            return false;
        };
        let clear = match event.event_type {
            EventType::TaskDone => true,
            EventType::NoteAdded
            | EventType::TaskUpdated
            | EventType::TaskClaimed
            | EventType::TaskTaken
            | EventType::TaskReleased => event.at > entry.observed_at,
            _ => false,
        };
        if clear {
            self.waits.remove(task);
        }
        clear
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct LlmSpawnKey {
    pub(super) kind: RunKind,
    pub(super) board: BoardSlug,
    pub(super) task_id: Option<TaskId>,
    pub(super) runner: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LlmSpawnFailEntry {
    pub(super) until: Timestamp,
    pub(super) attempts: u32,
    pub(super) observed_at: Timestamp,
    pub(super) task_stamp: Option<(Timestamp, i64)>,
    /// Engaged only when an older server without server-side `SpawnBackoff` re-offers the same
    /// unchanged target inside its backoff window. Never engaged against up-to-date servers.
    pub(super) hold_kind: bool,
}

/// Daemon-side fallback tracker for pull-dispatched LLM fast spawn failures (`agent-board-818`).
///
/// Mirrors the server's `30s -> 60s -> 120s -> 300s` exponential backoff so talking to an older
/// server that lacks server-side `SpawnBackoff` cannot tight-loop failed spawns. Against a
/// server with server-side `SpawnBackoff`, `hold_kind` stays `false` so unrelated tasks of the
/// same kind experience zero head-of-line blocking.
#[derive(Debug, Default)]
pub(super) struct LlmSpawnBackoff {
    pub(super) entries: std::collections::HashMap<LlmSpawnKey, LlmSpawnFailEntry>,
}

impl LlmSpawnBackoff {
    pub(super) fn key_for(claimed: &ClaimedRun) -> LlmSpawnKey {
        let task_id = match claimed.run.kind {
            RunKind::Worker | RunKind::Review | RunKind::Verdict | RunKind::Triage => {
                claimed.task_id.clone()
            }
            _ => None,
        };
        LlmSpawnKey {
            kind: claimed.run.kind,
            board: claimed.board.clone(),
            task_id,
            runner: claimed.run.runner.clone(),
        }
    }

    pub(super) fn record_failure(
        &mut self,
        claimed: &ClaimedRun,
        task_stamp: Option<(Timestamp, i64)>,
        now: Timestamp,
    ) -> (TimeDelta, Timestamp, u32) {
        let key = Self::key_for(claimed);
        let attempts = self
            .entries
            .get(&key)
            .filter(|e| now < e.until + LLM_SPAWN_BACKOFF_STREAK_RESET)
            .map_or(1, |e| e.attempts.saturating_add(1));
        let idx = usize::try_from(attempts.saturating_sub(1))
            .unwrap_or(LLM_SPAWN_BACKOFF_SECS.len() - 1)
            .min(LLM_SPAWN_BACKOFF_SECS.len() - 1);
        let delay = TimeDelta::seconds(LLM_SPAWN_BACKOFF_SECS[idx]);
        let until = now + delay;
        self.entries.insert(
            key,
            LlmSpawnFailEntry {
                until,
                attempts,
                observed_at: now,
                task_stamp,
                hold_kind: false,
            },
        );
        (delay, until, attempts)
    }

    pub(super) fn duplicate_in_backoff(
        &mut self,
        claimed: &ClaimedRun,
        current_stamp: Option<(Timestamp, i64)>,
        now: Timestamp,
    ) -> Option<(Timestamp, u32)> {
        let key = Self::key_for(claimed);
        let unchanged = {
            let entry = self.entries.get(&key)?;
            if now >= entry.until {
                return None;
            }
            match (entry.task_stamp, current_stamp) {
                (Some(prev), Some(curr)) => prev == curr,
                _ => true,
            }
        };
        if !unchanged {
            self.entries.remove(&key);
            return None;
        }
        let entry = self.entries.get_mut(&key)?;
        entry.hold_kind = true;
        Some((entry.until, entry.attempts))
    }

    pub(super) fn is_kind_held(&mut self, kind: RunKind, now: Timestamp) -> bool {
        let mut held = false;
        for (key, entry) in &mut self.entries {
            if now >= entry.until {
                entry.hold_kind = false;
            } else if key.kind == kind && entry.hold_kind {
                held = true;
            }
        }
        held
    }

    pub(super) fn clear_runner(&mut self, runner: &str) {
        self.entries.retain(|key, _| key.runner != runner);
    }

    pub(super) fn on_event(&mut self, event: &Event) -> bool {
        let mut woke_held = false;
        self.entries.retain(|key, entry| {
            let clear = if let Some(ref tid) = key.task_id
                && event.task.as_ref() == Some(tid)
            {
                match event.event_type {
                    EventType::TaskDone => true,
                    EventType::NoteAdded
                    | EventType::TaskUpdated
                    | EventType::TaskClaimed
                    | EventType::TaskTaken
                    | EventType::TaskReleased => event.at > entry.observed_at,
                    _ => false,
                }
            } else if key.kind == RunKind::Goal
                && event.board.as_ref() == Some(&key.board)
                && event.event_type == EventType::TaskDone
            {
                event.at > entry.observed_at
            } else {
                false
            };
            if clear {
                woke_held |= entry.hold_kind;
                false
            } else {
                true
            }
        });
        woke_held
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TccBackoffEntry {
    pub(super) until: Timestamp,
    pub(super) delay: TimeDelta,
    pub(super) attempts: u32,
    pub(super) project: PathBuf,
    pub(super) error: String,
}

/// Per-repo and per-project-path backoff tracker for macOS TCC privacy refusals
/// (`agent-board-778`).
///
/// When a local git/worktree operation hits a macOS TCC privacy refusal on a protected folder,
/// the affected repo keys and checkout path are excluded from `POST /v1/dispatch/claim` and
/// device heartbeats on this device for an exponentially growing window
/// ([`TCC_REPO_BACKOFF_FIRST`] to [`TCC_REPO_BACKOFF_MAX`]) so peer runners claim the work
/// cleanly and reconcile does not stall. Cleared immediately on `[projects]`/`[board_projects]`
/// config reload or after a successful git/worktree operation on that repo/path.
#[derive(Debug, Default)]
pub(super) struct TccRepoBackoff {
    pub(super) by_repo: BTreeMap<String, TccBackoffEntry>,
    pub(super) by_path: BTreeMap<PathBuf, TccBackoffEntry>,
}

impl TccRepoBackoff {
    /// Computes the next `(delay, until, attempts)` without mutating state so the caller can
    /// persist the Trail Rule record before activating the backoff.
    pub(super) fn next_schedule(
        &self,
        repos: &[String],
        project: &Path,
        now: Timestamp,
    ) -> (TimeDelta, Timestamp, u32) {
        let prev = self
            .by_path
            .get(project)
            .into_iter()
            .chain(repos.iter().filter_map(|r| self.by_repo.get(r)))
            // Reset backoff history if the previous window expired long enough ago.
            .filter(|e| now < e.until + TCC_REPO_BACKOFF_MAX)
            .max_by_key(|e| (e.attempts, e.delay));
        match prev {
            Some(prev) => {
                let delay = (prev.delay + prev.delay).min(TCC_REPO_BACKOFF_MAX);
                let attempts = prev.attempts.saturating_add(1);
                (delay, now + delay, attempts)
            }
            None => (TCC_REPO_BACKOFF_FIRST, now + TCC_REPO_BACKOFF_FIRST, 1),
        }
    }

    pub(super) fn record(
        &mut self,
        repos: &[String],
        project: PathBuf,
        delay: TimeDelta,
        until: Timestamp,
        attempts: u32,
        error: String,
    ) {
        let entry = TccBackoffEntry {
            until,
            delay,
            attempts,
            project: project.clone(),
            error,
        };
        self.by_path.insert(project, entry.clone());
        for repo in repos {
            self.by_repo.insert(repo.clone(), entry.clone());
        }
    }

    pub(super) fn is_repo_backed_off(&self, repo: &str, now: Timestamp) -> bool {
        self.by_repo.get(repo).is_some_and(|e| now < e.until)
    }

    pub(super) fn is_path_backed_off(&self, project: &Path, now: Timestamp) -> bool {
        self.by_path.get(project).is_some_and(|e| now < e.until)
    }

    pub(super) fn active_for(
        &self,
        repos: &[String],
        project: &Path,
        now: Timestamp,
    ) -> Option<&TccBackoffEntry> {
        self.by_path
            .get(project)
            .into_iter()
            .chain(repos.iter().filter_map(|r| self.by_repo.get(r)))
            .filter(|e| now < e.until)
            .max_by_key(|e| e.until)
    }

    #[cfg(test)]
    pub(super) fn filter_projects(
        &self,
        projects: &BTreeMap<String, PathBuf>,
        now: Timestamp,
    ) -> Vec<String> {
        let mut repos = BTreeSet::new();
        for (key, path) in projects {
            if let Some(norm) = normalize_repo(key)
                && !self.is_repo_backed_off(&norm, now)
                && !self.is_path_backed_off(path, now)
            {
                repos.insert(norm);
            }
        }
        repos.into_iter().collect()
    }

    pub(super) fn clear_for(&mut self, repos: &[String], project: &Path) {
        self.by_path.remove(project);
        for repo in repos {
            self.by_repo.remove(repo);
        }
    }

    pub(super) fn clear(&mut self) {
        self.by_repo.clear();
        self.by_path.clear();
    }
}

#[derive(Debug, Clone)]
pub(super) enum MissingLocalProject {
    /// Neither `[projects]` nor `[board_projects]` maps this run's repo/board on this device.
    Unconfigured { detail: String },
    /// A mapping exists in `config.toml`, but the configured checkout folder does not exist.
    FolderGone { path: PathBuf, detail: String },
}

impl MissingLocalProject {
    pub(super) fn detail(&self) -> &str {
        match self {
            Self::Unconfigured { detail } | Self::FolderGone { detail, .. } => detail,
        }
    }

    pub(super) fn path(&self) -> Option<&Path> {
        match self {
            Self::Unconfigured { .. } => None,
            Self::FolderGone { path, .. } => Some(path.as_path()),
        }
    }

    pub(super) fn kind_label(&self) -> &'static str {
        match self {
            Self::Unconfigured { .. } => "unconfigured",
            Self::FolderGone { .. } => "folder_gone",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MissingProjectHoldEntry {
    pub(super) until: Timestamp,
    pub(super) delay: TimeDelta,
    pub(super) attempts: u32,
    pub(super) error: String,
}

/// Per-board, per-repo, and per-project-path hold when a claimed run lacks a local checkout
/// (`agent-board-889`). Excludes missing-folder repos/paths from `available_repos` and
/// heartbeats, prevents repeated `Failed` runs from tripping `signal:runner:spawn_fail`, and
/// clears automatically on config reload or when the checkout becomes available again.
#[derive(Debug, Default)]
pub(super) struct MissingProjectBackoff {
    pub(super) by_board: BTreeMap<BoardSlug, MissingProjectHoldEntry>,
    pub(super) by_repo: BTreeMap<String, MissingProjectHoldEntry>,
    pub(super) by_path: BTreeMap<PathBuf, MissingProjectHoldEntry>,
}

impl MissingProjectBackoff {
    pub(super) fn next_schedule(
        &self,
        board: &BoardSlug,
        repos: &[String],
        path: Option<&Path>,
        now: Timestamp,
    ) -> (TimeDelta, Timestamp, u32) {
        let prev = self
            .by_board
            .get(board)
            .into_iter()
            .chain(path.and_then(|p| self.by_path.get(p)))
            .chain(repos.iter().filter_map(|r| self.by_repo.get(r)))
            .filter(|e| now < e.until + MISSING_PROJECT_BACKOFF_MAX)
            .max_by_key(|e| (e.attempts, e.delay));
        match prev {
            Some(prev) => {
                let delay = (prev.delay + prev.delay).min(MISSING_PROJECT_BACKOFF_MAX);
                let attempts = prev.attempts.saturating_add(1);
                (delay, now + delay, attempts)
            }
            None => (
                MISSING_PROJECT_BACKOFF_FIRST,
                now + MISSING_PROJECT_BACKOFF_FIRST,
                1,
            ),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record(
        &mut self,
        board: BoardSlug,
        repos: &[String],
        path: Option<PathBuf>,
        delay: TimeDelta,
        until: Timestamp,
        attempts: u32,
        error: String,
    ) {
        let entry = MissingProjectHoldEntry {
            until,
            delay,
            attempts,
            error,
        };
        self.by_board.insert(board, entry.clone());
        if let Some(path) = path {
            self.by_path.insert(path, entry.clone());
        }
        for repo in repos {
            self.by_repo.insert(repo.clone(), entry.clone());
        }
    }

    pub(super) fn is_board_held(&self, board: &BoardSlug, now: Timestamp) -> bool {
        self.by_board.get(board).is_some_and(|e| now < e.until)
    }

    pub(super) fn is_repo_held(&self, repo: &str, now: Timestamp) -> bool {
        self.by_repo.get(repo).is_some_and(|e| now < e.until)
    }

    pub(super) fn is_path_held(&self, path: &Path, now: Timestamp) -> bool {
        self.by_path.get(path).is_some_and(|e| now < e.until)
    }

    pub(super) fn active_for(
        &self,
        board: &BoardSlug,
        repos: &[String],
        path: Option<&Path>,
        now: Timestamp,
    ) -> Option<&MissingProjectHoldEntry> {
        self.by_board
            .get(board)
            .into_iter()
            .chain(path.and_then(|p| self.by_path.get(p)))
            .chain(repos.iter().filter_map(|r| self.by_repo.get(r)))
            .filter(|e| now < e.until)
            .max_by_key(|e| e.until)
    }

    pub(super) fn clear_for(&mut self, board: &BoardSlug, repos: &[String], path: &Path) {
        self.by_board.remove(board);
        self.by_path.remove(path);
        for repo in repos {
            self.by_repo.remove(repo);
        }
    }

    pub(super) fn clear(&mut self) {
        self.by_board.clear();
        self.by_repo.clear();
        self.by_path.clear();
    }
}

/// Typed marker attached directly at [`Runner::spawn`] when a runner fails with a
/// runner-wide authentication error (such as ACP `-32000: Authentication required`) so
/// `spawn_claimed_llm_run` never misclassifies board-server or git errors.
#[derive(Debug)]
pub(super) struct RunnerSpawnAuthError {
    pub(super) runner: String,
    pub(super) detail: String,
}

impl std::fmt::Display for RunnerSpawnAuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl std::error::Error for RunnerSpawnAuthError {}

/// Key in [`RunnerAuthBackoff`] for device-wide GitHub CLI (`gh`) authentication failures
/// (`agent-board-1147`). Because `"gh"` is not an advertised runner, backing it off withholds
/// only `RunKind::Merge` while leaving LLM and `housekeeping` work unaffected.
pub(super) const GH_AUTH_BACKOFF_KEY: &str = "gh";

/// Returns `true` when an error returned during deterministic merge indicates a device-wide
/// GitHub CLI (`gh`) authentication failure (such as HTTP 401, Bad Credentials, not logged
/// into any GitHub hosts, `gh auth login`, or invalid/expired token) rather than a
/// repo-scoped permission, 403/rate-limit, or 404 error (`agent-board-1147`).
pub(super) fn is_gh_auth_error(detail: &str) -> bool {
    let lower = detail.to_ascii_lowercase();
    if lower.contains("http 403")
        || lower.contains("http 404")
        || lower.contains("rate limit")
        || lower.contains("resource not accessible")
        || lower.contains("must have push access")
    {
        return false;
    }
    lower.contains("http 401")
        || lower.contains("401 unauthorized")
        || lower.contains("bad credentials")
        || lower.contains("not logged into any github hosts")
        || lower.contains("gh auth login")
        || lower.contains("invalid token")
        || lower.contains("token is invalid")
        || lower.contains("token has expired")
        || lower.contains("expired token")
        || lower.contains("requires authentication")
        || lower.contains("authentication failed")
        || lower.contains("failed to authenticate")
        || lower.contains("no oauth token")
        || (lower.contains("the token in ")
            && (lower.contains("invalid") || lower.contains("expired")))
}

/// Returns `true` when an error returned by [`Runner::spawn`] indicates a runner-wide
/// authentication failure on this device (e.g. ACP `-32000: Authentication required` or
/// `auth_required`) rather than a per-task defect.
pub(super) fn is_runner_auth_error(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("authentication required")
        || lower.contains("auth_required")
        || lower.contains("not authenticated")
        || lower.contains("authentication failed")
        || lower.contains("please sign in")
        || (lower.contains("-32000") && lower.contains("auth"))
}

/// Headless single-shot judge kinds that prefer `acp` and should not spill onto `t3` on the
/// same device while `acp` is temporarily in `runner_auth_backoffs` (`agent-board-987`).
pub(super) fn is_single_shot_judge_kind(kind: RunKind) -> bool {
    matches!(
        kind,
        RunKind::Review | RunKind::Verdict | RunKind::Triage | RunKind::Goal | RunKind::Curate
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RunnerAuthBackoffEntry {
    pub(super) until: Timestamp,
    pub(super) delay: TimeDelta,
    pub(super) attempts: u32,
    pub(super) error: String,
    /// Whether a Trail Rule record has already been written for withholding single-shot
    /// judge fallback during this backoff window (`agent-board-987`).
    pub(super) judge_withhold_recorded: bool,
}

/// Device-wide per-runner backoff tracker for runner authentication failures (`agent-board-825`).
///
/// Mirrors [`TccRepoBackoff`]: when a runner (such as `acp`) fails to spawn with a runner-wide
/// authentication error (`-32000: Authentication required`), that runner is omitted from
/// `POST /v1/dispatch/claim` and `PUT /v1/devices/{name}/heartbeat` for an exponentially growing
/// window (`60s -> 120s -> 300s`) so healthy peer devices claim runs cleanly instead of failing
/// every queued task on this host. Clears automatically on the next successful spawn after expiry.
#[derive(Debug, Default)]
pub(super) struct RunnerAuthBackoff {
    pub(super) by_runner: BTreeMap<String, RunnerAuthBackoffEntry>,
}

impl RunnerAuthBackoff {
    /// Computes the next `(delay, until, attempts)` without mutating state so the caller can
    /// persist the Trail Rule record before activating the backoff.
    pub(super) fn next_schedule(
        &self,
        runner: &str,
        now: Timestamp,
    ) -> (TimeDelta, Timestamp, u32) {
        let attempts = self
            .by_runner
            .get(runner)
            .filter(|e| now < e.until + RUNNER_AUTH_BACKOFF_STREAK_RESET)
            .map_or(1, |e| e.attempts.saturating_add(1));
        let idx = usize::try_from(attempts.saturating_sub(1))
            .unwrap_or(RUNNER_AUTH_BACKOFF_SECS.len() - 1)
            .min(RUNNER_AUTH_BACKOFF_SECS.len() - 1);
        let delay = TimeDelta::seconds(RUNNER_AUTH_BACKOFF_SECS[idx]);
        (delay, now + delay, attempts)
    }

    pub(super) fn record(
        &mut self,
        runner: String,
        delay: TimeDelta,
        until: Timestamp,
        attempts: u32,
        error: String,
    ) {
        self.by_runner.insert(
            runner,
            RunnerAuthBackoffEntry {
                until,
                delay,
                attempts,
                error,
                judge_withhold_recorded: false,
            },
        );
    }

    pub(super) fn mark_judge_withhold_recorded(&mut self, runner: &str) {
        if let Some(entry) = self.by_runner.get_mut(runner) {
            entry.judge_withhold_recorded = true;
        }
    }

    pub(super) fn is_backed_off(&self, runner: &str, now: Timestamp) -> bool {
        self.by_runner.get(runner).is_some_and(|e| now < e.until)
    }

    pub(super) fn active_for(
        &self,
        runner: &str,
        now: Timestamp,
    ) -> Option<&RunnerAuthBackoffEntry> {
        self.by_runner.get(runner).filter(|e| now < e.until)
    }

    pub(super) fn clear_for(&mut self, runner: &str) -> bool {
        self.by_runner.remove(runner).is_some()
    }
}

pub(super) fn repo_keys_for_run(
    repo_key: Option<&str>,
    board: &Board,
    task: Option<&Task>,
) -> Vec<String> {
    repo_keys_for_run_with_leases(repo_key, board, task, &[])
}

pub(super) fn repo_keys_for_run_with_leases(
    repo_key: Option<&str>,
    board: &Board,
    task: Option<&Task>,
    lease_repos: &[String],
) -> Vec<String> {
    let mut out = BTreeSet::new();
    if let Some(key) = repo_key.and_then(|r| board_proto::canonicalize_task_repo(r, &board.repos)) {
        out.insert(key);
        return out.into_iter().collect();
    }
    if let Some(key) = target_repo_for_task(board, task, lease_repos)
        .as_deref()
        .and_then(normalize_repo)
    {
        out.insert(key);
        return out.into_iter().collect();
    }
    for repo in &board.repos {
        if let Some(key) = normalize_repo(repo) {
            out.insert(key);
        }
    }
    out.into_iter().collect()
}

pub(super) fn project_for_target_repo_config(
    config: &Config,
    board: &Board,
    explicit_repo: Option<&str>,
    task: Option<&Task>,
    lease_repos: &[String],
) -> Option<(Option<String>, PathBuf)> {
    let target_repo = explicit_repo
        .map(|r| {
            board_proto::canonicalize_task_repo(r, &board.repos)
                .map_or(std::borrow::Cow::Borrowed(r), std::borrow::Cow::Owned)
        })
        .or_else(|| target_repo_for_task(board, task, lease_repos));
    if let Some(target_repo) = target_repo {
        if let Some(found) = lookup_project_repo(config, &target_repo) {
            return Some(found);
        }
        // Do not silently fall back to a different repository in `board.repos`: a task
        // targeting a specific repository must not be dispatched into another repo's
        // worktree. Only honor `[board_projects]` when this device has no per-repo
        // `[projects]` mapping for any of this board's repositories.
        let has_any_board_repo = board
            .repos
            .iter()
            .any(|repo| lookup_project_repo(config, repo).is_some());
        if !has_any_board_repo {
            return config
                .board_projects
                .get(&board.slug)
                .map(|path| (None, path.clone()));
        }
        return None;
    }
    for repo in &board.repos {
        if let Some(found) = lookup_project_repo(config, repo) {
            return Some(found);
        }
    }
    config
        .board_projects
        .get(&board.slug)
        .map(|path| (None, path.clone()))
}

pub(super) fn run_kind_str(kind: RunKind) -> &'static str {
    match kind {
        RunKind::Worker => "worker",
        RunKind::Review => "review",
        RunKind::Verdict => "verdict",
        RunKind::Triage => "triage",
        RunKind::Goal => "goal",
        RunKind::Curate => "curate",
        RunKind::Merge => "merge",
        RunKind::Housekeeping => "housekeeping",
        RunKind::Command => "command",
        RunKind::Interactive => "interactive",
        RunKind::Unknown => "unknown",
    }
}

pub(super) fn append_worktree_note(existing: Option<String>, extra: &str) -> String {
    match existing {
        Some(mut prev) if !prev.trim().is_empty() => {
            prev.push('\n');
            prev.push_str(extra);
            prev
        }
        _ => extra.to_owned(),
    }
}

impl Daemon {
    /// Adds the start of a hold by the device limit to the device's trail
    /// (`state/device-holds.jsonl`), once until the held task or judge starts: the time,
    /// the board, what is held, the limit and its `cause` (the device's load, or the count
    /// that another limit holds it by). It is the record of a held judge,
    /// which gets no note, and of a held task whose note the server did not take.
    pub(super) fn record_hold(
        &mut self,
        kind: &str,
        board: &BoardSlug,
        subject: &str,
        limit: usize,
        cause: &str,
        now: Timestamp,
    ) {
        let unread = self.running.as_ref().map(|r| r.unread.as_slice());
        let unread = unread.unwrap_or_default();
        // A hold whose cause changes to a T3 that does not answer gets a line of its own.
        let key = if unread.is_empty() {
            format!("{kind} {subject}")
        } else {
            format!("{kind} {subject} unread")
        };
        if self.state.holds.contains_key(&key) {
            return;
        }
        let record = serde_json::json!({
            "at": now,
            "kind": kind,
            "board": board,
            "device": self.ctx.device,
            "subject": subject,
            "limit": limit,
            "cause": cause,
            "others": self.other_turns(),
            "unread": unread,
        });
        match state::append_hold(&self.ctx.home, &record) {
            Ok(()) => {
                self.state.holds.insert(key, now);
            }
            Err(err) => tracing::warn!("recording that the device limit holds {key}: {err:#}"),
        }
    }

    /// Records on `task` that the device limit holds it, once until it starts, so that a
    /// reader of the board sees why a ready task did not start and what ran instead. A
    /// note that fails is logged and tried again; the hold is in the device's trail file
    /// either way.
    pub(super) async fn note_held(
        &mut self,
        task: &TaskId,
        agent: &AgentId,
        workers: usize,
        load: &str,
        now: Timestamp,
    ) {
        if self.state.hold_notes.contains_key(task) {
            return;
        }
        self.state.hold_notes.insert(task.clone(), now);
        let text = clip_note(format!(
            "The device limit holds this task: {load}; workers may take {workers}. The \
             dispatcher starts it when a slot is free, after the boards that waited longer. \
             The device keeps each hold in state/device-holds.jsonl."
        ));
        let client = self.client().with_agent(Some(agent.clone()));
        if let Err(err) = add_note(&client, task, agent, NoteKind::Note, text).await {
            self.state.hold_notes.remove(task);
            tracing::warn!("noting on {task} that the device limit holds it: {err:#}");
        }
    }

    /// Forgets the recorded hold of `subject`: it started, so a later hold is a new one.
    pub(super) fn hold_ended(&mut self, kind: &str, subject: &str) {
        self.state.holds.remove(&format!("{kind} {subject}"));
        self.state.holds.remove(&format!("{kind} {subject} unread"));
    }

    /// Persists an active per-board dispatcher warning to `$BOARD_HOME/state/dispatcher-warnings.json`
    /// without churning the file when the same warning is already active.
    pub(super) fn set_board_warning(
        &mut self,
        board: &BoardSlug,
        kind: &str,
        message: String,
        trail_file: Option<&str>,
        now: Timestamp,
    ) {
        let trail = trail_file.map(ToOwned::to_owned);
        if let Some(existing) = self.dispatcher_warnings.boards.get(board)
            && existing.kind == kind
            && existing.message == message
            && existing.trail_file == trail
            && existing.device == self.ctx.device
        {
            return;
        }
        self.dispatcher_warnings.boards.insert(
            board.clone(),
            state::DispatcherWarning {
                at: now,
                device: self.ctx.device.clone(),
                kind: kind.to_owned(),
                message,
                trail_file: trail,
            },
        );
        if let Err(err) = state::save_dispatcher_warnings(&self.ctx.home, &self.dispatcher_warnings)
        {
            tracing::warn!("saving dispatcher warnings for {board}: {err:#}");
        }
    }

    /// Clears any active dispatcher warning for `board` when its kind matches `kind`.
    pub(super) fn clear_board_warning_kind(&mut self, board: &BoardSlug, kind: &str) {
        if self
            .dispatcher_warnings
            .boards
            .get(board)
            .is_some_and(|w| w.kind == kind)
        {
            self.dispatcher_warnings.boards.remove(board);
            if let Err(err) =
                state::save_dispatcher_warnings(&self.ctx.home, &self.dispatcher_warnings)
            {
                tracing::warn!("saving dispatcher warnings after clearing {board}: {err:#}");
            }
        }
    }

    /// Persists or clears the device-wide T3 list-hold warning in
    /// `$BOARD_HOME/state/dispatcher-warnings.json` so `board status` surfaces an active T3
    /// hold alongside `state/device-holds.jsonl` (`agent-board-582` / `agent-board-588`).
    pub(super) fn sync_t3_hold_warning(&mut self, now: Timestamp) {
        if let Some(message) = self.load_unknown() {
            let mut changed = true;
            if let Some(existing) = self.dispatcher_warnings.device_hold.as_mut()
                && existing.kind == "t3_list_hold"
                && existing.device == self.ctx.device
            {
                if existing.message == message
                    && existing.trail_file.as_deref() == Some("state/device-holds.jsonl")
                {
                    changed = false;
                } else {
                    existing.message = message;
                    existing.trail_file = Some("state/device-holds.jsonl".to_owned());
                }
            } else {
                self.dispatcher_warnings.device_hold = Some(state::DispatcherWarning {
                    at: now,
                    device: self.ctx.device.clone(),
                    kind: "t3_list_hold".to_owned(),
                    message,
                    trail_file: Some("state/device-holds.jsonl".to_owned()),
                });
            }
            if changed
                && let Err(err) =
                    state::save_dispatcher_warnings(&self.ctx.home, &self.dispatcher_warnings)
            {
                tracing::warn!("saving device T3 hold warning: {err:#}");
            }
        } else if self.running.is_some()
            && self
                .dispatcher_warnings
                .device_hold
                .as_ref()
                .is_some_and(|w| w.kind == "t3_list_hold")
        {
            self.dispatcher_warnings.device_hold = None;
            if let Err(err) =
                state::save_dispatcher_warnings(&self.ctx.home, &self.dispatcher_warnings)
            {
                tracing::warn!("saving dispatcher warnings after clearing T3 hold: {err:#}");
            }
        }
    }

    /// Current T3 thread-listing holds from the most recent `running_threads` check on a T3
    /// runner (`None` when this device is not running T3 or has not checked T3 yet).
    pub(super) fn current_t3_list_holds(&self) -> Option<Vec<T3ListHold>> {
        if self.runner.kind() == "t3" && self.runners.get("t3").is_some() {
            self.running.as_ref().map(device::Running::t3_list_holds)
        } else {
            None
        }
    }

    /// True when the current T3 list-hold state needs an immediate heartbeat refresh: either
    /// a hold is active and differs from what was last reported, or a previously reported
    /// hold just cleared.
    pub(super) fn t3_holds_heartbeat_dirty(&self) -> bool {
        let Some(holds) = self.current_t3_list_holds() else {
            return false;
        };
        if !holds.is_empty() {
            self.last_reported_t3_holds.as_ref() != Some(&holds)
        } else {
            self.last_reported_t3_holds
                .as_ref()
                .is_some_and(|prev| !prev.is_empty())
        }
    }

    /// Writes a Trail Rule hold to `$BOARD_HOME/state/device-holds.jsonl` (once per hold spell)
    /// and updates `$BOARD_HOME/state/dispatcher-warnings.json` when dispatch for `board` is held
    /// because this device lacks its local project folder (`agent-board-594`). Returns `true`
    /// when a new hold spell started.
    pub(super) fn record_board_missing_project_hold(
        &mut self,
        board: &Board,
        missing: &MissingLocalProject,
        now: Timestamp,
    ) -> bool {
        let detail = missing.detail();
        let subject = board.slug.as_str();
        if self
            .dispatcher_warnings
            .boards
            .get(&board.slug)
            .is_some_and(|w| w.kind == "missing_project" && w.message != detail)
        {
            self.hold_ended("missing_project", subject);
        }
        let key = format!("missing_project {subject}");
        let is_new = !self.state.holds.contains_key(&key);
        self.record_hold("missing_project", &board.slug, subject, 0, detail, now);
        self.set_board_warning(
            &board.slug,
            "missing_project",
            detail.to_owned(),
            Some("state/device-holds.jsonl"),
            now,
        );
        is_new
    }

    /// Ends any board-level missing-project hold and clears its active warning for `slug`.
    pub(super) fn clear_board_missing_project_hold(&mut self, slug: &BoardSlug) {
        self.hold_ended("missing_project", slug.as_str());
        self.clear_board_warning_kind(slug, "missing_project");
    }

    /// Removes active `missing_project` warnings for known boards whose local project now
    /// resolves after a `config.toml` reload.
    pub(super) fn clear_resolved_missing_project_warnings(&mut self) {
        let resolved: Vec<BoardSlug> = self
            .dispatcher_warnings
            .boards
            .iter()
            .filter(|(slug, w)| {
                w.kind == "missing_project"
                    && self
                        .boards
                        .get(*slug)
                        .is_some_and(|board| self.check_host_project(board).is_ok())
            })
            .map(|(slug, _)| slug.clone())
            .collect();
        for slug in resolved {
            self.clear_board_missing_project_hold(&slug);
        }
    }

    /// Drops active dispatcher warnings for boards no longer present on the server.
    pub(super) fn retain_board_warnings(&mut self) {
        let before = self.dispatcher_warnings.boards.len();
        self.dispatcher_warnings
            .boards
            .retain(|slug, _| self.boards.contains_key(slug));
        if self.dispatcher_warnings.boards.len() != before
            && let Err(err) =
                state::save_dispatcher_warnings(&self.ctx.home, &self.dispatcher_warnings)
        {
            tracing::warn!("saving pruned dispatcher warnings: {err:#}");
        }
    }

    /// Proactive pull-dispatch check: records a Trail Rule hold and active warning for any
    /// active autopilot board eligible on this device (listed in `home_devices` or with empty
    /// `home_devices`) or active off-autopilot home board whose local project is missing on this
    /// device, and clears holds once the project is configured and present (`agent-board-594`).
    pub(super) fn reconcile_pull_missing_project_holds(
        &mut self,
        boards: &[Board],
        now: Timestamp,
    ) {
        for board in boards {
            let managed_here = board.status == BoardStatus::Active
                && ((board.autopilot
                    && (board.home_devices.is_empty()
                        || board.home_devices.contains(&self.ctx.device)))
                    || self.judges_proposals(board));
            if !managed_here {
                if !self
                    .missing_project_backoffs
                    .is_board_held(&board.slug, now)
                {
                    self.clear_board_missing_project_hold(&board.slug);
                }
                continue;
            }
            match self.check_host_project(board) {
                Ok(_) => {
                    if !self
                        .missing_project_backoffs
                        .is_board_held(&board.slug, now)
                    {
                        self.clear_board_missing_project_hold(&board.slug);
                    }
                }
                Err(missing) => {
                    // If `execute_claimed_run` already recorded a pull-claim hold for this board
                    // into `state/daemon-drops.jsonl`, keep that trail record without duplicating.
                    if self
                        .missing_project_backoffs
                        .is_board_held(&board.slug, now)
                    {
                        continue;
                    }
                    if self.record_board_missing_project_hold(board, &missing, now) {
                        tracing::warn!("dispatcher of {}: {}", board.slug, missing.detail());
                    }
                }
            }
        }
        self.retain_board_warnings();
    }

    /// Writes a Trail Rule record to `$BOARD_HOME/state/daemon-drops.jsonl` before dropping,
    /// holding, refusing, or giving back work (`docs/DESIGN.md`, "The trail rule",
    /// `agent-board-539`).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_drop(
        &self,
        kind: &str,
        board: Option<&BoardSlug>,
        task: Option<&TaskId>,
        agent: Option<&AgentId>,
        cause: &str,
        subject: serde_json::Value,
        now: Timestamp,
    ) -> Option<PathBuf> {
        let record = serde_json::json!({
            "at": now,
            "kind": kind,
            "device": self.ctx.device,
            "board": board,
            "task": task,
            "agent": agent,
            "cause": cause,
            "subject": subject,
        });
        match state::append_daemon_drop(&self.ctx.home, &record) {
            Ok(path) => Some(path),
            Err(err) => {
                tracing::warn!("recording trail drop {kind}: {err:#}");
                None
            }
        }
    }

    /// Writes a Trail Rule record to `$BOARD_HOME/state/daemon-drops.jsonl` and backs off
    /// claiming runs for `repos`/`project` on this device after a macOS TCC privacy refusal
    /// (`agent-board-778`). Returns `(backoff_until, trail_path)`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_tcc_repo_backoff(
        &mut self,
        board: &BoardSlug,
        task: Option<&TaskId>,
        run_id: Option<&RunId>,
        repos: &[String],
        project: &Path,
        detail: &str,
        now: Timestamp,
    ) -> (Timestamp, Option<PathBuf>) {
        let (delay, until, attempts) = self.tcc_repo_backoffs.next_schedule(repos, project, now);
        let repo_label = if repos.is_empty() {
            project.display().to_string()
        } else {
            repos.join(", ")
        };
        let cause = format!(
            "macOS TCC privacy refusal on {repo_label} ({}); backing off claims on {} for {}s \
             until {} (attempt {attempts}): {detail}",
            project.display(),
            self.ctx.device,
            delay.num_seconds(),
            until.to_rfc3339(),
        );
        // Record before acting (Trail Rule).
        let trail_path = self.record_drop(
            "tcc_repo_backoff",
            Some(board),
            task,
            None,
            &cause,
            serde_json::json!({
                "repos": repos,
                "project": project,
                "run_id": run_id,
                "backoff_secs": delay.num_seconds(),
                "backoff_until": until,
                "attempts": attempts,
                "error": detail,
            }),
            now,
        );
        self.tcc_repo_backoffs.record(
            repos,
            project.to_path_buf(),
            delay,
            until,
            attempts,
            detail.to_owned(),
        );
        tracing::warn!(
            "macOS TCC privacy refusal on {repo_label} ({}); backed off for {}s until {} \
             (attempt {attempts}, trail: {})",
            project.display(),
            delay.num_seconds(),
            until.to_rfc3339(),
            trail_path
                .as_deref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "write failed".to_owned()),
        );
        (until, trail_path)
    }

    pub(super) fn clear_tcc_repo_backoff(&mut self, repos: &[String], project: &Path) {
        self.tcc_repo_backoffs.clear_for(repos, project);
    }

    /// Writes a Trail Rule record to `$BOARD_HOME/state/daemon-drops.jsonl` and holds
    /// `board`/`repos`/`path` locally when a claimed run has no local `[projects]`/
    /// `[board_projects]` entry or its configured folder is missing on disk (`agent-board-889`).
    /// Returns `(hold_until, trail_path)`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_missing_project_hold(
        &mut self,
        board: &BoardSlug,
        claimed: &ClaimedRun,
        runner: &str,
        repos: &[String],
        missing: &MissingLocalProject,
        now: Timestamp,
    ) -> (Timestamp, Option<PathBuf>) {
        if let Some(active) = self
            .missing_project_backoffs
            .active_for(board, repos, missing.path(), now)
            .cloned()
        {
            let cause = format!(
                "{} (held on {} until {}, attempt {})",
                missing.detail(),
                self.ctx.device,
                active.until.to_rfc3339(),
                active.attempts,
            );
            let trail_path = self.record_drop(
                "missing_local_project_cancelled",
                Some(board),
                claimed.task_id.as_ref(),
                None,
                &cause,
                serde_json::json!({
                    "run_id": claimed.run.id,
                    "kind": claimed.run.kind,
                    "runner": runner,
                    "repos": repos,
                    "path": missing.path(),
                    "missing_kind": missing.kind_label(),
                    "backoff_until": active.until,
                    "attempts": active.attempts,
                    "error": missing.detail(),
                }),
                now,
            );
            return (active.until, trail_path);
        }

        let (delay, until, attempts) =
            self.missing_project_backoffs
                .next_schedule(board, repos, missing.path(), now);
        let cause = format!(
            "{} (holding on {} for {}s until {}, attempt {})",
            missing.detail(),
            self.ctx.device,
            delay.num_seconds(),
            until.to_rfc3339(),
            attempts,
        );
        // Record before acting (Trail Rule).
        let trail_path = self.record_drop(
            "missing_local_project",
            Some(board),
            claimed.task_id.as_ref(),
            None,
            &cause,
            serde_json::json!({
                "run_id": claimed.run.id,
                "kind": claimed.run.kind,
                "runner": runner,
                "repos": repos,
                "path": missing.path(),
                "missing_kind": missing.kind_label(),
                "backoff_secs": delay.num_seconds(),
                "backoff_until": until,
                "attempts": attempts,
                "error": missing.detail(),
            }),
            now,
        );
        self.set_board_warning(
            board,
            "missing_project",
            missing.detail().to_owned(),
            trail_path.as_ref().map(|_| "state/daemon-drops.jsonl"),
            now,
        );
        self.missing_project_backoffs.record(
            board.clone(),
            repos,
            missing.path().map(Path::to_path_buf),
            delay,
            until,
            attempts,
            missing.detail().to_owned(),
        );
        tracing::warn!(
            "{}: {} (held for {}s until {}, attempt {}, trail: {})",
            board,
            missing.detail(),
            delay.num_seconds(),
            until.to_rfc3339(),
            attempts,
            trail_path
                .as_deref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "write failed".to_owned()),
        );
        (until, trail_path)
    }

    /// Configured repositories that are not currently in macOS TCC privacy backoff or
    /// missing-local-project hold at `now` (checked by both normalized repo key and local
    /// checkout path so shared paths or `[board_projects]` holds also suppress sibling
    /// `[projects]` entries).
    pub(super) fn available_repos(&self, now: Timestamp) -> Vec<String> {
        let mut repos = BTreeSet::new();
        for (key, path) in &self.ctx.config.projects {
            if let Some(norm) = normalize_repo(key)
                && !self.tcc_repo_backoffs.is_repo_backed_off(&norm, now)
                && !self.tcc_repo_backoffs.is_path_backed_off(path, now)
                && !self.missing_project_backoffs.is_repo_held(&norm, now)
                && !self.missing_project_backoffs.is_path_held(path, now)
            {
                repos.insert(norm);
            }
        }
        repos.into_iter().collect()
    }

    /// Whether any `[board_projects]` checkout is not currently in macOS TCC privacy backoff
    /// or missing-local-project hold.
    pub(super) fn has_healthy_board_project(&self, now: Timestamp) -> bool {
        self.ctx.config.board_projects.iter().any(|(slug, path)| {
            !self.tcc_repo_backoffs.is_path_backed_off(path, now)
                && !self.missing_project_backoffs.is_board_held(slug, now)
                && !self.missing_project_backoffs.is_path_held(path, now)
        })
    }

    /// Writes a Trail Rule record to `$BOARD_HOME/state/daemon-drops.jsonl` and backs off
    /// `runner` device-wide (omitting it from `dispatch/claim` and device heartbeats) after
    /// a runner-wide authentication error such as ACP `-32000: Authentication required`
    /// (`agent-board-825`). Returns `(backoff_until, trail_path)`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_runner_auth_backoff(
        &mut self,
        board: &BoardSlug,
        task: Option<&TaskId>,
        run_id: Option<&RunId>,
        runner: &str,
        detail: &str,
        now: Timestamp,
    ) -> (Timestamp, Option<PathBuf>) {
        let (delay, until, attempts) = self.runner_auth_backoffs.next_schedule(runner, now);
        let cause = format!(
            "runner {runner} authentication failure on {}; backing off {runner} device-wide for \
             {}s until {} (attempt {attempts}): {detail}",
            self.ctx.device,
            delay.num_seconds(),
            until.to_rfc3339(),
        );
        // Record before acting (Trail Rule).
        let trail_path = self.record_drop(
            "runner_auth_backoff",
            Some(board),
            task,
            None,
            &cause,
            serde_json::json!({
                "runner": runner,
                "run_id": run_id,
                "backoff_secs": delay.num_seconds(),
                "backoff_until": until,
                "attempts": attempts,
                "error": detail,
            }),
            now,
        );
        self.runner_auth_backoffs.record(
            runner.to_owned(),
            delay,
            until,
            attempts,
            detail.to_owned(),
        );
        tracing::warn!(
            "runner {runner} authentication failure on {}; backed off device-wide for {}s until \
             {} (attempt {attempts}, trail: {})",
            self.ctx.device,
            delay.num_seconds(),
            until.to_rfc3339(),
            trail_path
                .as_deref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "write failed".to_owned()),
        );
        (until, trail_path)
    }

    pub(super) fn clear_runner_auth_backoff(&mut self, runner: &str) {
        if self.runner_auth_backoffs.clear_for(runner)
            && runner == "acp"
            && matches!(self.usage_source, UsageSource::Antigravity { .. })
        {
            self.antigravity_usage_failures = 0;
            self.usage_retry_at = None;
        }
    }

    /// Advertised runner kinds for device heartbeats excluding any runner currently in
    /// device-wide authentication backoff at `now`.
    pub(super) fn available_advertised_runners(&self, now: Timestamp) -> Vec<String> {
        self.warn_unregistered_runners_once();
        device::advertised_runners(&self.ctx.config, &self.runners.kinds())
            .into_iter()
            .filter(|r| !self.runner_auth_backoffs.is_backed_off(r, now))
            .collect()
    }

    /// Runner kinds for `POST /v1/dispatch/claim` excluding any runner currently in
    /// device-wide authentication backoff at `now`.
    pub(super) fn available_claim_runners(&self, now: Timestamp) -> Vec<String> {
        self.warn_unregistered_runners_once();
        device::claim_runners(&self.ctx.config, &self.runners.kinds())
            .into_iter()
            .filter(|r| !self.runner_auth_backoffs.is_backed_off(r, now))
            .collect()
    }

    /// Returns the active `"acp"` authentication backoff entry when `"acp"` is configured and
    /// registered as a claim runner on this device (`agent-board-987`).
    ///
    /// Devices without `"acp"` configured return `None` so they retain their normal `"t3"`
    /// fallback for headless single-shot judges.
    pub(super) fn active_acp_auth_backoff(&self, now: Timestamp) -> Option<RunnerAuthBackoffEntry> {
        let active = self.runner_auth_backoffs.active_for("acp", now)?;
        let acp_configured = device::claim_runners(&self.ctx.config, &self.runners.kinds())
            .iter()
            .any(|r| r == "acp");
        acp_configured.then(|| active.clone())
    }

    /// Whether device-wide GitHub CLI (`gh`) authentication backoff is active at `now`
    /// (`agent-board-1147`).
    pub(super) fn is_gh_auth_backed_off(&self, now: Timestamp) -> bool {
        self.runner_auth_backoffs
            .is_backed_off(GH_AUTH_BACKOFF_KEY, now)
    }
}
